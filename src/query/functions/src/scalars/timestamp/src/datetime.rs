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

use std::iter::once;
use std::sync::Arc;

use chrono::DateTime;
use chrono::Datelike;
use chrono::NaiveDate;
use chrono::TimeDelta;
use chrono::Timelike;
use chrono::Utc;
use chrono::format::Fixed;
use chrono::format::Item;
use chrono::format::Numeric;
use chrono::format::Parsed;
use chrono::format::StrftimeItems;
use chrono::format::parse_and_remainder;
use chrono_tz::Tz;
use databend_common_base::runtime::catch_unwind;
use databend_common_column::buffer::Buffer;
use databend_common_column::types::timestamp_tz;
use databend_common_exception::ErrorCode;
use databend_common_expression::Column;
use databend_common_expression::EvalContext;
use databend_common_expression::Function;
use databend_common_expression::FunctionContext;
use databend_common_expression::FunctionDomain;
use databend_common_expression::FunctionFactory;
use databend_common_expression::FunctionRegistry;
use databend_common_expression::FunctionSignature;
use databend_common_expression::PartialEvalPolicy;
use databend_common_expression::Scalar;
use databend_common_expression::Value;
use databend_common_expression::error_to_null;
use databend_common_expression::serialize::EPOCH_DAYS_FROM_CE;
use databend_common_expression::try_vectorize_with_builder_1_arg;
use databend_common_expression::try_vectorize_with_builder_2_arg;
use databend_common_expression::try_vectorize_with_builder_2_arg_with_policy;
use databend_common_expression::try_vectorize_with_builder_3_arg;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DateType;
use databend_common_expression::types::NullableType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::StringType;
use databend_common_expression::types::TimestampType;
use databend_common_expression::types::date::DATE_MAX;
use databend_common_expression::types::date::DATE_MIN;
use databend_common_expression::types::date::check_date;
use databend_common_expression::types::date::check_input_year;
use databend_common_expression::types::date::clamp_date;
use databend_common_expression::types::date::string_to_date;
use databend_common_expression::types::nullable::NullableDomain;
use databend_common_expression::types::number::Int64Type;
use databend_common_expression::types::number::SimpleDomain;
use databend_common_expression::types::number::UInt64Type;
use databend_common_expression::types::string::StringDomain;
use databend_common_expression::types::timestamp::MICROS_PER_SEC;
use databend_common_expression::types::timestamp::TIMESTAMP_MAX;
use databend_common_expression::types::timestamp::TIMESTAMP_MIN;
use databend_common_expression::types::timestamp::check_timestamp;
use databend_common_expression::types::timestamp::check_timezone_offset;
use databend_common_expression::types::timestamp::clamp_timestamp;
use databend_common_expression::types::timestamp::string_to_timestamp;
use databend_common_expression::types::timestamp_tz::TimestampTzType;
use databend_common_expression::utils::auto_detect_datetime::auto_detect_date;
use databend_common_expression::utils::auto_detect_datetime::auto_detect_timestamp;
use databend_common_expression::utils::auto_detect_datetime::int64_to_timestamp;
use databend_common_expression::utils::auto_detect_datetime::parse_epoch_str;
use databend_common_expression::utils::auto_detect_datetime::parse_timestamp_tz_with_auto;
use databend_common_expression::vectorize_with_builder_1_arg;
use databend_common_expression::vectorize_with_builder_2_arg;
use databend_common_timezone::components_from_timestamp;
use databend_common_timezone::fast_utc_from_local;
use databend_common_timezone::offset_seconds_at;
use databend_common_timezone::wall_clock_is_monotonic;
use dtparse::parse;
use num_traits::AsPrimitive;

use crate::date_arithmetic::timestamp_tz_components_via_lut;
use crate::date_conversion::calc_date_to_timestamp;
use crate::date_format::pg_format_to_strftime;
use crate::fixed_offset::FixedOffset;
use crate::fixed_offset::local_dates;
use crate::interval::civil_date_to_days;
use crate::timezone_arg::register_timestamp_with_timezone;

const MONTHS_PER_YEAR: i64 = 12;
const YEARS_PER_CENTURY: i64 = 100;
const TWO_DIGIT_YEAR_WINDOW_START: i64 = 1969;
const HOURS_PER_HALF_DAY: u32 = 12;
const MAX_FRACTIONAL_SECOND_DIGITS: usize = 9;

pub fn register(registry: &mut FunctionRegistry) {
    // cast(xx AS timestamp)
    // to_timestamp(xx)
    registry.register_context_dependent(register_string_to_timestamp);
    registry.register_context_dependent(register_date_to_timestamp);
    registry.register_context_dependent(register_date_to_timestamp_tz);
    register_number_to_timestamp(registry);
    registry.register_context_dependent(register_timestamp_to_timestamp_tz);
    registry.register_context_dependent(register_timestamp_tz_to_timestamp);

    // cast(xx AS timestamp_ntz), cast(timestamp_ntz AS string)
    crate::timestamp_ntz::register(registry);

    // cast(xx AS date)
    // to_date(xx)
    registry.register_context_dependent(register_string_to_date);
    registry.register_context_dependent(register_timestamp_to_date);
    registry.register_context_dependent(register_timestamp_tz_to_date);
    register_number_to_date(registry);

    // cast([date | timestamp] AS string)
    // to_string([date | timestamp])
    registry.register_context_dependent(crate::date_format::register);

    // cast([date | timestamp] AS [uint8 | int8 | ...])
    // to_[uint8 | int8 | ...]([date | timestamp])
    crate::date_extract::register_cast(registry);

    // [add | subtract]_[years | months | days | hours | minutes | seconds]([date | timestamp], number)
    // date_[add | sub]([year | quarter | month | week | day | hour | minute | second], [date | timestamp], number)
    // [date | timestamp] [+ | -] interval number [year | quarter | month | week | day | hour | minute | second]
    // date_diff([year | quarter | month | week | day | hour | minute | second], [date | timestamp], [date | timestamp])
    // [date | timestamp] +/- [date | timestamp]
    // datesub([year | quarter | month | week | day | hour | minute | second], [date | timestamp], [date | timestamp])
    // The number of complete partitions between the dates.
    registry.register_context_dependent(crate::date_arithmetic::register);

    // now, today, yesterday, tomorrow
    crate::date_conversion::register_real_time_functions(registry);

    // to_*([date | timestamp]) -> number
    // Only the overloads that read the session are registered as context dependent.
    crate::date_extract::register(registry);

    // to_*([date | timestamp]) -> [date | timestamp]
    crate::date_round::register(registry);

    // [date | timestamp] +/- number
    registry.register_context_dependent(crate::date_arithmetic::register_timestamp_add_sub);

    // convert_timezone( target_timezone, 'timestamp')
    registry.register_context_dependent(register_convert_timezone);

    // date_from_parts(year, month, day)
    // timestamp_from_parts(year, month, day, hour, minute, second [, nanosecond])
    // timestamp_tz_from_parts(year, month, day, hour, minute, second [, nanosecond] [, time_zone])
    register_date_from_parts(registry);
    registry.register_context_dependent(register_timestamp_from_parts);
    registry.register_context_dependent(register_timestamp_tz_from_parts);

    // to_date(timestamp, time_zone)
    register_timestamp_to_date_with_timezone(registry);
}

/// The casts between dates, timestamps and their numeric and string forms.
///
/// Known issue: a number out of the range of Date or Timestamp converts to `DATE_MIN` or
/// `TIMESTAMP_MIN` instead of failing, for `CAST` and `TRY_CAST` alike (`clamp_date`,
/// `clamp_timestamp`). This is the conversion policy since #16634, and is kept.
pub fn register_casts(registry: &mut FunctionRegistry) {
    let int64 = DataType::Number(NumberDataType::Int64);
    for (src, dest) in [
        (DataType::String, DataType::Date),
        (DataType::String, DataType::Timestamp),
        (DataType::String, DataType::TimestampTz),
        (DataType::String, DataType::TimestampNtz),
        (DataType::Date, DataType::Timestamp),
        (DataType::Timestamp, DataType::Date),
        (DataType::Timestamp, DataType::TimestampTz),
        (DataType::TimestampTz, DataType::Timestamp),
        (DataType::Date, DataType::TimestampTz),
        (DataType::TimestampTz, DataType::Date),
        (int64.clone(), DataType::Timestamp),
        (int64.clone(), DataType::Date),
        (DataType::Date, int64.clone()),
        (DataType::Timestamp, int64),
    ] {
        registry.register_cast(Some(src), dest);
    }
}

fn int64_domain_to_timestamp_domain<T: AsPrimitive<i64>>(
    domain: &SimpleDomain<T>,
) -> Option<SimpleDomain<i64>> {
    // Numeric AUTO conversion is monotonic only within one unit segment.
    let unit = |n: i64| {
        if -31536000000 < n && n < 31536000000 {
            0
        } else if -31536000000000 < n && n < 31536000000000 {
            1
        } else {
            2
        }
    };
    let min = domain.min.as_();
    let max = domain.max.as_();
    if unit(min) != unit(max) || (min < 0 && max > 0 && unit(min) != 0) {
        // Clamping both endpoints to the minimum must not hide valid interior values.
        // Supply the full domain explicitly instead of invoking the monotonic fallback.
        return Some(SimpleDomain {
            min: TIMESTAMP_MIN,
            max: TIMESTAMP_MAX,
        });
    }
    let min_value = int64_to_timestamp(min);
    let max_value = int64_to_timestamp(max);
    if unit(min) == 2 && (min < TIMESTAMP_MIN || max > TIMESTAMP_MAX) {
        return Some(if max < TIMESTAMP_MIN || min > TIMESTAMP_MAX {
            SimpleDomain {
                min: TIMESTAMP_MIN,
                max: TIMESTAMP_MIN,
            }
        } else {
            // Overflow maps to the minimum, not to the nearest endpoint.
            SimpleDomain {
                min: TIMESTAMP_MIN,
                max: max.min(TIMESTAMP_MAX),
            }
        });
    }
    Some(SimpleDomain {
        min: min_value,
        max: max_value,
    })
}

fn timestamp_domain_to_timestamp_tz_domain(
    _domain: &SimpleDomain<i64>,
) -> Option<SimpleDomain<timestamp_tz>> {
    // We cannot infer a reliable offset without evaluating against the runtime timezone,
    // so skip static domain narrowing to avoid incorrect planner assumptions.
    None
}

fn timestamp_tz_domain_to_timestamp_domain(
    domain: &SimpleDomain<timestamp_tz>,
) -> Option<SimpleDomain<i64>> {
    // Only the UTC microsecond domain is preserved by this cast.
    // Values outside the SQL range must never reach datetime consumers.
    Some(SimpleDomain {
        min: check_timestamp(domain.min.timestamp()).ok()?,
        max: check_timestamp(domain.max.timestamp()).ok()?,
    })
}

/// Safe upper bound on `|offset_seconds|` for every IANA timezone in `chrono_tz`
/// (real-world IANA offsets lie within `[-12h, +14h]`; `18h` leaves generous margin).
const MAX_IANA_TZ_OFFSET_MICROS: i64 = 18 * 3600 * MICROS_PER_SEC;

#[inline]
fn tz_offset_seconds(tz: &Tz, ts_micros: i64) -> i32 {
    offset_seconds_at(tz, ts_micros.div_euclid(MICROS_PER_SEC))
        .unwrap_or_else(|| components_from_timestamp(ts_micros, tz).offset_seconds)
}

#[inline]
fn shift_timestamp_checked(ts_micros: i64, delta_micros: i64) -> Option<i64> {
    ts_micros
        .checked_add(delta_micros)
        .filter(|result| (TIMESTAMP_MIN..=TIMESTAMP_MAX).contains(result))
}

fn convert_timezone_domain(
    func_ctx: &FunctionContext,
    target_tz_domain: &StringDomain,
    src_domain: &SimpleDomain<i64>,
) -> FunctionDomain<TimestampType> {
    // Only narrow when `target_tz` is a known valid singleton timezone string;
    // otherwise an invalid timezone string may throw at runtime.
    let Some(max_tz) = &target_tz_domain.max else {
        return FunctionDomain::MayThrow;
    };
    if target_tz_domain.min != *max_tz {
        return FunctionDomain::MayThrow;
    }
    let Ok(target_tz) = target_tz_domain.min.parse::<Tz>() else {
        return FunctionDomain::MayThrow;
    };

    let source_tz = &func_ctx.tz;
    let src_fixed = wall_clock_is_monotonic(source_tz, src_domain.min, src_domain.max)
        .then(|| offset_seconds_at(source_tz, src_domain.min.div_euclid(MICROS_PER_SEC)))
        .flatten();
    let tgt_fixed = wall_clock_is_monotonic(&target_tz, src_domain.min, src_domain.max)
        .then(|| offset_seconds_at(&target_tz, src_domain.min.div_euclid(MICROS_PER_SEC)))
        .flatten();

    let (min_delta, max_delta) = match (src_fixed, tgt_fixed) {
        (Some(src_off), Some(tgt_off)) => {
            let delta = (tgt_off - src_off) as i64 * MICROS_PER_SEC;
            (delta, delta)
        }
        (Some(src_off), None) => {
            let src_micros = src_off as i64 * MICROS_PER_SEC;
            (
                -MAX_IANA_TZ_OFFSET_MICROS - src_micros,
                MAX_IANA_TZ_OFFSET_MICROS - src_micros,
            )
        }
        (None, Some(tgt_off)) => {
            let tgt_micros = tgt_off as i64 * MICROS_PER_SEC;
            (
                tgt_micros - MAX_IANA_TZ_OFFSET_MICROS,
                tgt_micros + MAX_IANA_TZ_OFFSET_MICROS,
            )
        }
        (None, None) => (
            -2 * MAX_IANA_TZ_OFFSET_MICROS,
            2 * MAX_IANA_TZ_OFFSET_MICROS,
        ),
    };

    match (
        shift_timestamp_checked(src_domain.min, min_delta),
        shift_timestamp_checked(src_domain.max, max_delta),
    ) {
        (Some(min), Some(max)) => FunctionDomain::Domain(SimpleDomain { min, max }),
        _ => FunctionDomain::MayThrow,
    }
}

fn eval_convert_timezone_scalar_tz_column(
    target_tz_str: &str,
    ts_col: &Buffer<i64>,
    ctx: &mut EvalContext,
) -> Option<Value<TimestampType>> {
    // Preserve `PartialEvalPolicy::SkipInactiveRows`: never error when no row is active.
    let has_inactive = ctx.validity.as_ref().is_some_and(|v| v.null_count() > 0);
    if ts_col.is_empty()
        || ctx
            .validity
            .as_ref()
            .is_some_and(|v| v.null_count() == ts_col.len())
    {
        return Some(Value::Column(Buffer::from(vec![0i64; ts_col.len()])));
    }

    let Ok(target_tz) = target_tz_str.parse::<Tz>() else {
        // Fall back to the generic per-row path to emit identical per-row errors.
        return None;
    };

    let source_tz = ctx.func_ctx.tz;
    // Fast path: when both source and target timezones have constant UTC offsets
    // across all active timestamps and neither extreme overflows, shifting every
    // row is a single auto-vectorized integer add.
    {
        let active = has_inactive.then(|| ctx.validity.as_ref().unwrap());
        if let (Some(src_offset), Some(tgt_offset)) = (
            FixedOffset::of(ts_col, active, &source_tz, 0),
            FixedOffset::of(ts_col, active, &target_tz, 0),
        ) {
            let delta = tgt_offset.micros - src_offset.micros;
            if shift_timestamp_checked(src_offset.min, delta).is_some()
                && shift_timestamp_checked(src_offset.max, delta).is_some()
            {
                return Some(Value::Column(
                    ts_col.iter().map(|&ts| ts.wrapping_add(delta)).collect(),
                ));
            }
        }
    }

    // DST-crossing or near-boundary path: still parse `target_tz` only once.
    let mut output = Vec::with_capacity(ts_col.len());
    for (idx, &src_timestamp) in ts_col.iter().enumerate() {
        if has_inactive && ctx.validity.as_ref().is_some_and(|v| !v.get_bit(idx)) {
            output.push(0);
            continue;
        }
        let delta = (tz_offset_seconds(&target_tz, src_timestamp)
            - tz_offset_seconds(&source_tz, src_timestamp)) as i64
            * MICROS_PER_SEC;
        match shift_timestamp_checked(src_timestamp, delta) {
            Some(result) => output.push(result),
            None => {
                output.push(0);
                ctx.set_error(
                    idx,
                    "Invalid date: converted timestamp is out of range".to_string(),
                );
            }
        }
    }
    Some(Value::Column(output.into()))
}

fn register_convert_timezone(registry: &mut FunctionRegistry) {
    // 2 arguments function [target_timezone, src_timestamp]
    let fallback = try_vectorize_with_builder_2_arg_with_policy::<
        StringType,
        TimestampType,
        TimestampType,
        _,
    >(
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

            let delta = (tz_offset_seconds(&t_tz, src_timestamp)
                - tz_offset_seconds(source_tz, src_timestamp)) as i64
                * MICROS_PER_SEC;
            match shift_timestamp_checked(src_timestamp, delta) {
                Some(result) => output.push(result),
                None => {
                    output.push(0);
                    return Err("Invalid date: converted timestamp is out of range".to_string());
                }
            }
            Ok(())
        },
    );

    registry.register_passthrough_nullable_2_arg::<StringType, TimestampType, TimestampType, _, _>(
        "convert_timezone",
        convert_timezone_domain,
        move |target_tz, src_timestamp, ctx| {
            if let (Value::Scalar(tz_str), Value::Column(ts_col)) = (&target_tz, &src_timestamp) {
                if let Some(result) = eval_convert_timezone_scalar_tz_column(tz_str, ts_col, ctx) {
                    return result;
                }
            }
            fallback(target_tz, src_timestamp, ctx)
        },
    );
}

/// Parse a string to timestamp with full fallback chain:
/// ISO -> epoch+auto -> dtparse.
#[allow(clippy::result_large_err)]
fn parse_string_to_timestamp(val: &str, func_ctx: &FunctionContext) -> Result<i64, ErrorCode> {
    // Layer 1: ISO parse
    let iso_err = match string_to_timestamp(val, &func_ctx.tz) {
        Ok(ts) => return Ok(ts),
        Err(e) if e.code() == ErrorCode::INVALID_TIMEZONE => return Err(e),
        Err(e) => e,
    };
    // Layer 2+3: Epoch detection + AUTO structured format detection
    if func_ctx.enable_auto_detect_datetime_format {
        if let Some(micros) = parse_epoch_str(val) {
            return Ok(micros);
        }
        if let Some(micros) = auto_detect_timestamp(val, &func_ctx.tz)? {
            return Ok(micros);
        }
    }
    // Layer 4: function-only dtparse fallback (not reused by VARIANT/COPY)
    if !func_ctx.enable_strict_datetime_parser {
        let dtparse_result = catch_unwind(|| {
            parse(val)
                .map_err(|err| ErrorCode::BadArguments(format!("{err}")))
                .and_then(|(naive_dt, offset)| {
                    let naive_dt = match offset {
                        Some(off) => format!("{}{}", naive_dt, off),
                        None => naive_dt.to_string(),
                    };
                    string_to_timestamp(naive_dt, &func_ctx.tz)
                })
        })
        .unwrap_or_else(|_| {
            Err(ErrorCode::BadArguments(format!(
                "TIMESTAMP '{}' is not recognized.",
                val
            )))
        });
        {
            let ts = dtparse_result?;
            return Ok(ts);
        }
    }
    Err(iso_err)
}

/// Parse a string to date with full fallback chain:
/// ISO -> numeric-day+auto -> dtparse.
#[allow(clippy::result_large_err)]
fn parse_string_to_date(val: &str, func_ctx: &FunctionContext) -> Result<i32, ErrorCode> {
    // Layer 1: ISO parse
    let iso_err = match string_to_date(val, &func_ctx.tz) {
        Ok(days) => return Ok(days),
        Err(e) => e,
    };
    // Layer 2+3: Numeric day + AUTO structured format detection
    if func_ctx.enable_auto_detect_datetime_format {
        if let Ok(days) = val.parse::<i64>() {
            return Ok(clamp_date(days));
        }
        if let Some(days) = auto_detect_date(val) {
            return Ok(days);
        }
    }
    // Layer 4: function-only dtparse fallback (not reused by VARIANT/COPY)
    if !func_ctx.enable_strict_datetime_parser {
        let dtparse_result = catch_unwind(|| {
            parse(val)
                .map_err(|err| ErrorCode::BadArguments(format!("{err}")))
                .and_then(|(naive_dt, _)| string_to_date(naive_dt.to_string(), &func_ctx.tz))
        })
        .unwrap_or_else(|_| {
            Err(ErrorCode::BadArguments(format!(
                "Date '{}' is not recognized.",
                val
            )))
        });
        {
            let days = dtparse_result?;
            return Ok(days);
        }
    }
    Err(iso_err)
}

fn register_string_to_timestamp(registry: &mut FunctionRegistry) {
    registry.register_aliases("to_date", &["str_to_date", "date"]);
    registry.register_aliases("to_year", &["str_to_year", "year"]);
    registry.register_aliases("to_day_of_month", &["day", "dayofmonth"]);
    registry.register_aliases("to_day_of_year", &["dayofyear"]);
    registry.register_aliases("to_month", &["month"]);
    registry.register_aliases("to_quarter", &["quarter"]);
    registry.register_aliases("to_week_of_year", &["week", "weekofyear"]);

    registry.register_aliases("to_timestamp", &["to_datetime", "str_to_timestamp"]);
    registry.register_aliases("try_to_timestamp", &["try_to_datetime"]);

    registry.register_passthrough_nullable_1_arg::<StringType, TimestampType, _>(
        "to_timestamp",
        // String ordering does not preserve timestamp ordering across accepted
        // formats or timezone offsets. Valid endpoints can also enclose invalid strings.
        |_, _| FunctionDomain::MayThrow,
        eval_string_to_timestamp,
    );
    registry.register_combine_nullable_1_arg::<StringType, TimestampType, _, _>(
        "try_to_timestamp",
        |_, _| FunctionDomain::Full,
        error_to_null(eval_string_to_timestamp),
    );

    fn eval_string_to_timestamp(
        val: Value<StringType>,
        ctx: &mut EvalContext,
    ) -> Value<TimestampType> {
        try_vectorize_with_builder_1_arg::<StringType, TimestampType, _>(|val, output, ctx| {
            match parse_string_to_timestamp(val, ctx.func_ctx) {
                Ok(micros) => output.push(micros),
                Err(e) => {
                    output.push(0);
                    return Err(format!("cannot parse to type `TIMESTAMP`. {}", e));
                }
            }
            Ok(())
        })(val, ctx)
    }

    registry.register_passthrough_nullable_1_arg::<StringType, TimestampTzType, _>(
        "to_timestamp_tz",
        |_, _| FunctionDomain::MayThrow,
        eval_string_to_timestamp_tz,
    );
    registry.register_combine_nullable_1_arg::<StringType, TimestampTzType, _, _>(
        "try_to_timestamp_tz",
        |_, _| FunctionDomain::Full,
        error_to_null(eval_string_to_timestamp_tz),
    );

    fn eval_string_to_timestamp_tz(
        val: Value<StringType>,
        ctx: &mut EvalContext,
    ) -> Value<TimestampTzType> {
        try_vectorize_with_builder_1_arg::<StringType, TimestampTzType, _>(|val, output, ctx| {
            match parse_timestamp_tz_with_auto(
                val,
                &ctx.func_ctx.tz,
                ctx.func_ctx.enable_auto_detect_datetime_format,
            ) {
                Ok(ts_tz) => output.push(ts_tz),
                Err(e) => {
                    output.push(timestamp_tz::new(0, 0));
                    return Err(format!("cannot parse to type `TIMESTAMP_TZ`. {}", e));
                }
            }
            Ok(())
        })(val, ctx)
    }

    registry.register_combine_nullable_2_arg::<StringType, StringType, TimestampType, _, _>(
        "to_timestamp",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_2_arg::<StringType, StringType, NullableType<TimestampType>, _>(
            |timestamp, format, output, ctx| {
                match string_to_format_datetime(timestamp, format, ctx, true) {
                    Ok((ts, need_null)) => {
                        if need_null {
                            output.push_null();
                        } else {
                            output.push(ts);
                        }
                    }
                    Err(e) => {
                        output.push(0);
                        return Err(e.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_combine_nullable_2_arg::<StringType, StringType, TimestampType, _, _>(
        "try_to_timestamp",
        |_, _, _| FunctionDomain::MayThrow,
        vectorize_with_builder_2_arg::<StringType, StringType, NullableType<TimestampType>>(
            |timestamp, format, output, ctx| match string_to_format_datetime(
                timestamp, format, ctx, true,
            ) {
                Ok((ts, need_null)) => {
                    if need_null {
                        output.push_null();
                    } else {
                        output.push(ts);
                    }
                }
                Err(_) => {
                    output.push_null();
                }
            },
        ),
    );

    registry.register_combine_nullable_2_arg::<StringType, StringType, DateType, _, _>(
        "to_date",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_2_arg::<StringType, StringType, NullableType<DateType>, _>(
            |date_string, format, output, ctx| {
                if format.is_empty() {
                    output.push_null();
                } else {
                    let format = if ctx.func_ctx.date_format_style == *"oracle" {
                        pg_format_to_strftime(format)
                    } else {
                        format.to_string()
                    };
                    match parse_date_with_format(date_string, &format) {
                        Ok(days) => {
                            output.push(days);
                        }
                        Err(e) => {
                            output.push_null();
                            return Err(e);
                        }
                    }
                }
                Ok(())
            },
        ),
    );
    registry.register_combine_nullable_2_arg::<StringType, StringType, DateType, _, _>(
        "try_to_date",
        |_, _, _| FunctionDomain::MayThrow,
        vectorize_with_builder_2_arg::<StringType, StringType, NullableType<DateType>>(
            |date, format, output, ctx| {
                if format.is_empty() {
                    output.push_null();
                } else {
                    let format = if ctx.func_ctx.date_format_style == *"oracle" {
                        pg_format_to_strftime(format)
                    } else {
                        format.to_string()
                    };
                    match parse_date_with_format(date, &format) {
                        Ok(days) => {
                            output.push(days);
                        }
                        Err(_) => {
                            output.push_null();
                        }
                    }
                }
            },
        ),
    );
}

fn parse_date_with_format(value: &str, format: &str) -> Result<i32, String> {
    let date = NaiveDate::parse_from_str(value, format).map_err(|err| err.to_string())?;
    check_input_year(date.year()).map_err(|err| err.message())?;
    check_date(i64::from(date.num_days_from_ce() - EPOCH_DAYS_FROM_CE))
}

fn ensure_formatted_timestamp_range(micros: i64) -> Result<i64, Box<ErrorCode>> {
    check_timestamp(micros).map_err(|err| Box::new(ErrorCode::BadArguments(err)))
}

fn complete_two_digit_year(year_mod_100: i32) -> i64 {
    let century = TWO_DIGIT_YEAR_WINDOW_START.div_euclid(YEARS_PER_CENTURY);
    let year = century * YEARS_PER_CENTURY + i64::from(year_mod_100);
    if year < TWO_DIGIT_YEAR_WINDOW_START {
        year + YEARS_PER_CENTURY
    } else {
        year
    }
}

fn apply_meridiem(parsed: &mut Parsed, is_pm: bool) {
    let hour = match (parsed.hour_div_12(), parsed.hour_mod_12()) {
        (Some(div), Some(rem)) => div * HOURS_PER_HALF_DAY + rem,
        (None, Some(0)) => HOURS_PER_HALF_DAY,
        (None, Some(rem)) => rem,
        _ => 0,
    };
    let hour = hour % HOURS_PER_HALF_DAY + u32::from(is_pm) * HOURS_PER_HALF_DAY;
    parsed.hour_div_12 = Some(hour / HOURS_PER_HALF_DAY);
    parsed.hour_mod_12 = Some(hour % HOURS_PER_HALF_DAY);
}

fn parse_bare_fraction<'a>(parsed: &mut Parsed, input: &'a str) -> Result<&'a str, Box<ErrorCode>> {
    let digits = input
        .trim_start()
        .bytes()
        .take(MAX_FRACTIONAL_SECOND_DIGITS)
        .take_while(u8::is_ascii_digit)
        .count();
    let trimmed = input.trim_start();
    let mut fraction = String::with_capacity(digits + 1);
    fraction.push('.');
    fraction.push_str(&trimmed[..digits]);

    let mut field = Parsed::new();
    parse_and_remainder(&mut field, &fraction, once(Item::Fixed(Fixed::Nanosecond)))
        .map_err(|err| Box::new(ErrorCode::BadArguments(err.to_string())))?;
    let nanosecond = field
        .nanosecond()
        .ok_or_else(|| Box::new(ErrorCode::BadArguments("Missing fractional second")))?;
    parsed
        .set_nanosecond(i64::from(nanosecond))
        .map_err(|err| Box::new(ErrorCode::BadArguments(err.to_string())))?;

    let consumed = input.len() - trimmed.len() + digits;
    Ok(&input[consumed..])
}

fn parse_formatted_fields<'a>(
    parsed: &mut Parsed,
    input: &'a str,
    format: &str,
) -> Result<&'a str, Box<ErrorCode>> {
    let mut has_bare_fraction = false;
    let mut has_24_hour = false;
    let mut has_meridiem = false;
    for item in StrftimeItems::new(format) {
        has_bare_fraction |= matches!(item, Item::Numeric(Numeric::Nanosecond, _));
        has_24_hour |= matches!(item, Item::Numeric(Numeric::Hour, _));
        has_meridiem |= matches!(item, Item::Fixed(Fixed::LowerAmPm | Fixed::UpperAmPm));
    }

    if !(has_bare_fraction || has_24_hour && has_meridiem) {
        return parse_and_remainder(parsed, input, StrftimeItems::new(format))
            .map_err(|err| Box::new(ErrorCode::BadArguments(err.to_string())));
    }

    let mut remainder = input;
    let mut is_pm = None;
    for item in StrftimeItems::new(format) {
        match &item {
            Item::Fixed(Fixed::LowerAmPm | Fixed::UpperAmPm) => {
                let mut field = Parsed::new();
                remainder = parse_and_remainder(&mut field, remainder, once(item))
                    .map_err(|err| Box::new(ErrorCode::BadArguments(err.to_string())))?;
                is_pm = field.hour_div_12().map(|value| value == 1);
            }
            Item::Numeric(Numeric::Nanosecond, _) => {
                remainder = parse_bare_fraction(parsed, remainder)?;
            }
            _ => {
                remainder = parse_and_remainder(parsed, remainder, once(item))
                    .map_err(|err| Box::new(ErrorCode::BadArguments(err.to_string())))?;
            }
        }
    }

    if let Some(is_pm) = is_pm {
        apply_meridiem(parsed, is_pm);
    }
    Ok(remainder)
}

fn complete_formatted_timestamp_fields(parsed: &mut Parsed) -> Result<(), Box<ErrorCode>> {
    match (parsed.year(), parsed.year_div_100(), parsed.year_mod_100()) {
        (None, Some(century), None) => parsed
            .set_year(i64::from(century) * YEARS_PER_CENTURY)
            .map_err(|err| Box::new(ErrorCode::BadArguments(err.to_string())))?,
        (None, None, Some(year)) => parsed
            .set_year(complete_two_digit_year(year))
            .map_err(|err| Box::new(ErrorCode::BadArguments(err.to_string())))?,
        _ => {}
    }
    if parsed.isoyear().is_none()
        && parsed.isoyear_div_100().is_none()
        && let Some(year) = parsed.isoyear_mod_100()
    {
        parsed
            .set_isoyear(complete_two_digit_year(year))
            .map_err(|err| Box::new(ErrorCode::BadArguments(err.to_string())))?;
    }

    let epoch = DateTime::<Utc>::UNIX_EPOCH;
    match (parsed.hour_div_12(), parsed.hour_mod_12()) {
        (None, None) => parsed
            .set_hour(i64::from(epoch.hour()))
            .map_err(|err| Box::new(ErrorCode::BadArguments(err.to_string())))?,
        (None, Some(hour)) => parsed
            .set_ampm(hour == 0)
            .map_err(|err| Box::new(ErrorCode::BadArguments(err.to_string())))?,
        (Some(_), None) => parsed
            .set_hour12(i64::from(HOURS_PER_HALF_DAY))
            .map_err(|err| Box::new(ErrorCode::BadArguments(err.to_string())))?,
        (Some(_), Some(_)) => {}
    }
    if parsed.minute().is_none() {
        parsed
            .set_minute(i64::from(epoch.minute()))
            .map_err(|err| Box::new(ErrorCode::BadArguments(err.to_string())))?;
    }
    if parsed.second().is_none() {
        parsed
            .set_second(i64::from(epoch.second()))
            .map_err(|err| Box::new(ErrorCode::BadArguments(err.to_string())))?;
    }

    let has_alternate_date = parsed.ordinal().is_some()
        || parsed.isoweek().is_some()
        || parsed.week_from_sun().is_some()
        || parsed.week_from_mon().is_some();
    if !has_alternate_date {
        if parsed.day().is_none() {
            parsed
                .set_day(i64::from(epoch.day()))
                .map_err(|err| Box::new(ErrorCode::BadArguments(err.to_string())))?;
        }
        if parsed.month().is_none() {
            parsed
                .set_month(i64::from(epoch.month()))
                .map_err(|err| Box::new(ErrorCode::BadArguments(err.to_string())))?;
        }
        if parsed.year().is_none()
            && parsed.year_div_100().is_none()
            && parsed.year_mod_100().is_none()
        {
            parsed
                .set_year(i64::from(epoch.year()))
                .map_err(|err| Box::new(ErrorCode::BadArguments(err.to_string())))?;
        }
    }
    Ok(())
}

fn string_to_format_datetime(
    timestamp: &str,
    format: &str,
    ctx: &mut EvalContext,
    _parse_timestamp: bool,
) -> Result<(i64, bool), Box<ErrorCode>> {
    if format.is_empty() {
        return Ok((0, true));
    }

    let raw_format = format;
    let format = if ctx.func_ctx.date_format_style == *"oracle" {
        pg_format_to_strftime(format)
    } else {
        format.to_string()
    };

    let mut parsed = Parsed::new();
    let remainder = parse_formatted_fields(&mut parsed, timestamp, &format)?;
    if let Some(offset) = parsed.offset() {
        check_timezone_offset(offset).map_err(Box::new)?;
    }
    if !ctx.func_ctx.parse_datetime_ignore_remainder && !remainder.is_empty() {
        return Err(Box::new(ErrorCode::BadArguments(format!(
            "Can not fully parse timestamp {timestamp} by format {format}",
        ))));
    }
    if parsed.second().is_some_and(|second| second > 59) {
        return Err(Box::new(ErrorCode::BadArguments(
            "Seconds out of range, expected a value between 0 and 59",
        )));
    }

    let parsed_unix_timestamp = parsed.timestamp();
    let has_civil_fields = parsed.year().is_some()
        || parsed.year_div_100().is_some()
        || parsed.year_mod_100().is_some()
        || parsed.month().is_some()
        || parsed.day().is_some()
        || parsed.ordinal().is_some()
        || parsed.isoweek().is_some()
        || parsed.week_from_sun().is_some()
        || parsed.week_from_mon().is_some()
        || parsed.weekday().is_some();
    let has_time_fields = parsed.hour_div_12().is_some()
        || parsed.hour_mod_12().is_some()
        || parsed.minute().is_some()
        || parsed.second().is_some()
        || parsed.nanosecond().is_some();
    let has_timezone = parsed.offset().is_some();

    if let Some(seconds) = parsed_unix_timestamp {
        if has_civil_fields || has_time_fields || has_timezone {
            return Err(Box::new(ErrorCode::BadArguments(format!(
                "Can't parse '{timestamp}' as timestamp with format '{raw_format}'"
            ))));
        }
        let micros = seconds
            .checked_mul(MICROS_PER_SEC)
            .ok_or_else(|| Box::new(ErrorCode::BadArguments("Timestamp is out of range")))?;
        return Ok((ensure_formatted_timestamp_range(micros)?, false));
    }

    complete_formatted_timestamp_fields(&mut parsed)?;

    let local = parsed.to_naive_datetime_with_offset(0).map_err(|err| {
        Box::new(ErrorCode::BadArguments(format!(
            "{timestamp} to datetime error {err}"
        )))
    })?;
    let micro = local.and_utc().timestamp_subsec_micros();

    let micros = match parsed.offset() {
        Some(offset) => local
            .and_utc()
            .timestamp()
            .checked_sub(i64::from(offset))
            .and_then(|seconds| seconds.checked_mul(MICROS_PER_SEC))
            .and_then(|seconds| seconds.checked_add(i64::from(micro))),
        None => fast_utc_from_local(
            &ctx.func_ctx.tz,
            local.year(),
            local.month() as u8,
            local.day() as u8,
            local.hour() as u8,
            local.minute() as u8,
            local.second() as u8,
            micro,
        ),
    }
    .ok_or_else(|| Box::new(ErrorCode::BadArguments("Timestamp is out of range")))?;

    Ok((ensure_formatted_timestamp_range(micros)?, false))
}

fn register_date_to_timestamp(registry: &mut FunctionRegistry) {
    registry.register_passthrough_nullable_1_arg::<DateType, TimestampType, _>(
        "to_timestamp",
        |ctx, domain| {
            date_domain_to_timestamp_domain(ctx, domain)
                .map(FunctionDomain::Domain)
                .unwrap_or(FunctionDomain::MayThrow)
        },
        eval_date_to_timestamp,
    );
    registry.register_combine_nullable_1_arg::<DateType, TimestampType, _, _>(
        "try_to_timestamp",
        |ctx, domain| {
            if let Some(domain) = date_domain_to_timestamp_domain(ctx, domain) {
                FunctionDomain::Domain(NullableDomain {
                    has_null: false,
                    value: Some(Box::new(domain)),
                })
            } else {
                FunctionDomain::Full
            }
        },
        error_to_null(eval_date_to_timestamp),
    );

    fn eval_date_to_timestamp(val: Value<DateType>, ctx: &mut EvalContext) -> Value<TimestampType> {
        try_vectorize_with_builder_1_arg::<DateType, TimestampType, _>(|val, output, ctx| {
            match calc_date_to_timestamp(val, &ctx.func_ctx.tz) {
                Ok(t) => output.push(t),
                Err(e) => {
                    output.push(0);
                    return Err(e);
                }
            }
            Ok(())
        })(val, ctx)
    }
}

fn date_domain_to_timestamp_domain(
    ctx: &FunctionContext,
    domain: &SimpleDomain<i32>,
) -> Option<SimpleDomain<i64>> {
    Some(SimpleDomain {
        min: calc_date_to_timestamp(domain.min, &ctx.tz).ok()?,
        max: calc_date_to_timestamp(domain.max, &ctx.tz).ok()?,
    })
}

fn register_date_to_timestamp_tz(registry: &mut FunctionRegistry) {
    registry.register_passthrough_nullable_1_arg::<DateType, TimestampTzType, _>(
        "to_timestamp_tz",
        |_, _| FunctionDomain::MayThrow,
        eval_date_to_timestamp_tz,
    );
    registry.register_combine_nullable_1_arg::<DateType, TimestampTzType, _, _>(
        "try_to_timestamp_tz",
        |_, _| FunctionDomain::Full,
        error_to_null(eval_date_to_timestamp_tz),
    );

    fn eval_date_to_timestamp_tz(
        val: Value<DateType>,
        ctx: &mut EvalContext,
    ) -> Value<TimestampTzType> {
        try_vectorize_with_builder_1_arg::<DateType, TimestampTzType, _>(|val, output, ctx| {
            let timestamp = match calc_date_to_timestamp(val, &ctx.func_ctx.tz) {
                Ok(timestamp) => timestamp,
                Err(err) => {
                    output.push(timestamp_tz::default());
                    return Err(err);
                }
            };
            let components = components_from_timestamp(timestamp, &ctx.func_ctx.tz);
            output.push(timestamp_tz::new(timestamp, components.offset_seconds));
            Ok(())
        })(val, ctx)
    }
}

fn register_timestamp_to_timestamp_tz(registry: &mut FunctionRegistry) {
    registry.register_passthrough_nullable_1_arg::<TimestampType, TimestampTzType, _>(
        "to_timestamp_tz",
        |_, domain| {
            timestamp_domain_to_timestamp_tz_domain(domain)
                .map(FunctionDomain::Domain)
                .unwrap_or(FunctionDomain::MayThrow)
        },
        eval_timestamp_to_timestamp_tz,
    );
    registry.register_combine_nullable_1_arg::<TimestampType, TimestampTzType, _, _>(
        "try_to_timestamp_tz",
        |_, domain| {
            if let Some(domain) = timestamp_domain_to_timestamp_tz_domain(domain) {
                FunctionDomain::Domain(NullableDomain {
                    has_null: false,
                    value: Some(Box::new(domain)),
                })
            } else {
                FunctionDomain::Full
            }
        },
        error_to_null(eval_timestamp_to_timestamp_tz),
    );

    fn eval_timestamp_to_timestamp_tz(
        val: Value<TimestampType>,
        ctx: &mut EvalContext,
    ) -> Value<TimestampTzType> {
        try_vectorize_with_builder_1_arg::<TimestampType, TimestampTzType, _>(|val, output, ctx| {
            // Both types hold the UTC instant, so the cast keeps it and only takes the offset
            // of the session time zone at that instant.
            let timestamp = match check_timestamp(val) {
                Ok(timestamp) => timestamp,
                Err(err) => {
                    output.push(timestamp_tz::default());
                    return Err(err);
                }
            };
            let offset = components_from_timestamp(timestamp, &ctx.func_ctx.tz).offset_seconds;
            output.push(timestamp_tz::new(timestamp, offset));
            Ok(())
        })(val, ctx)
    }
}

fn register_timestamp_tz_to_timestamp(registry: &mut FunctionRegistry) {
    registry.register_1_arg::<TimestampTzType, TimestampType, _>(
        "to_timestamp",
        |_, domain| {
            timestamp_tz_domain_to_timestamp_domain(domain)
                .map(FunctionDomain::Domain)
                .unwrap_or(FunctionDomain::MayThrow)
        },
        |val, _| val.timestamp(),
    );
}

fn register_number_to_timestamp(registry: &mut FunctionRegistry) {
    registry.register_passthrough_nullable_1_arg::<Int64Type, TimestampType, _>(
        "to_timestamp",
        |_, domain| {
            int64_domain_to_timestamp_domain(domain)
                .map(FunctionDomain::Domain)
                .unwrap_or(FunctionDomain::MayThrow)
        },
        eval_number_to_timestamp,
    );
    registry.register_combine_nullable_1_arg::<Int64Type, TimestampType, _, _>(
        "try_to_timestamp",
        |_, domain| {
            if let Some(domain) = int64_domain_to_timestamp_domain(domain) {
                FunctionDomain::Domain(NullableDomain {
                    has_null: false,
                    value: Some(Box::new(domain)),
                })
            } else {
                FunctionDomain::Full
            }
        },
        error_to_null(eval_number_to_timestamp),
    );

    registry.register_passthrough_nullable_2_arg::<Int64Type, UInt64Type, TimestampType, _, _>(
        "to_timestamp",
        |_, _, _| FunctionDomain::Full,
        eval_scaled_timestamp,
    );
    registry.register_passthrough_nullable_2_arg::<Int64Type, UInt64Type, TimestampType, _, _>(
        "try_to_timestamp",
        |_, _, _| FunctionDomain::Full,
        eval_scaled_timestamp,
    );

    fn eval_scaled_timestamp(
        val: Value<Int64Type>,
        scale: Value<UInt64Type>,
        ctx: &mut EvalContext,
    ) -> Value<TimestampType> {
        vectorize_with_builder_2_arg::<Int64Type, UInt64Type, TimestampType>(
            |val, scale, output, _| {
                let mut n = val.saturating_mul(10i64.pow(6 - scale.min(6) as u32));
                clamp_timestamp(&mut n);
                output.push(n);
            },
        )(val, scale, ctx)
    }

    fn eval_number_to_timestamp(
        val: Value<Int64Type>,
        ctx: &mut EvalContext,
    ) -> Value<TimestampType> {
        vectorize_with_builder_1_arg::<Int64Type, TimestampType>(|val, output, _| {
            output.push(int64_to_timestamp(val));
        })(val, ctx)
    }
}

/// The dates of the strings in `d`, or `MayThrow` when a bound does not parse. The bounds of a
/// string domain do not prove that the strings between them parse, so a row may fail either way.
fn string_domain_to_date_domain(
    ctx: &FunctionContext,
    d: &StringDomain,
) -> FunctionDomain<DateType> {
    // AUTO accepts epoch days as well as date strings, so string order cannot bound the dates.
    if ctx.enable_auto_detect_datetime_format {
        return FunctionDomain::MayThrow;
    }

    let max = d.max.clone().unwrap_or_default();
    let mut res = Vec::with_capacity(2);
    for (i, v) in [&d.min, &max].iter().enumerate() {
        if i == 1 && d.max.is_none() {
            // the max domain is unbounded
            res.push(DATE_MAX);
            break;
        }

        let mut extend_num = 0;
        let mut d = string_to_date(v, &ctx.tz);
        if d.is_err()
            && v.len() > 10
            && let Some(prefix) = v.get(..10)
        {
            d = string_to_date(prefix, &ctx.tz);
            if i == 0 {
                extend_num = -1;
            } else {
                extend_num = 1;
            }
        }

        if d.is_err() {
            return FunctionDomain::MayThrow;
        }
        let days = d.unwrap();
        res.push(days + extend_num);
    }

    FunctionDomain::MayThrowDomain(SimpleDomain {
        min: res[0].clamp(DATE_MIN, DATE_MAX),
        max: res[1].clamp(DATE_MIN, DATE_MAX),
    })
}

fn register_string_to_date(registry: &mut FunctionRegistry) {
    registry.register_passthrough_nullable_1_arg::<StringType, DateType, _>(
        "to_date",
        string_domain_to_date_domain,
        eval_string_to_date,
    );
    registry.register_combine_nullable_1_arg::<StringType, DateType, _, _>(
        "try_to_date",
        |_, _| FunctionDomain::Full,
        error_to_null(eval_string_to_date),
    );

    fn eval_string_to_date(val: Value<StringType>, ctx: &mut EvalContext) -> Value<DateType> {
        try_vectorize_with_builder_1_arg::<StringType, DateType, _>(|val, output, ctx| {
            match parse_string_to_date(val, ctx.func_ctx) {
                Ok(days) => output.push(days),
                Err(e) => {
                    output.push(0);
                    return Err(format!("cannot parse to type `DATE`. {}", e));
                }
            }
            Ok(())
        })(val, ctx)
    }
}

fn register_timestamp_to_date(registry: &mut FunctionRegistry) {
    registry.register_passthrough_nullable_1_arg::<TimestampType, DateType, _>(
        "to_date",
        |ctx, domain| {
            timestamp_domain_to_date_domain(ctx, domain)
                .map(FunctionDomain::Domain)
                .unwrap_or(FunctionDomain::MayThrow)
        },
        eval_timestamp_to_date,
    );
    registry.register_combine_nullable_1_arg::<TimestampType, DateType, _, _>(
        "try_to_date",
        |ctx, domain| match timestamp_domain_to_date_domain(ctx, domain) {
            Some(domain) => FunctionDomain::Domain(NullableDomain {
                has_null: false,
                value: Some(Box::new(domain)),
            }),
            None => FunctionDomain::Full,
        },
        error_to_null(eval_timestamp_to_date),
    );

    fn eval_timestamp_to_date(val: Value<TimestampType>, ctx: &mut EvalContext) -> Value<DateType> {
        if let Value::Column(col) = &val
            && let Some(days) = local_dates(col, ctx.validity.as_ref(), &ctx.func_ctx.tz)
        {
            return Value::Column(days);
        }
        try_vectorize_with_builder_1_arg::<TimestampType, DateType, _>(|val, output, ctx| {
            match timestamp_to_date_days(val, &ctx.func_ctx.tz) {
                Ok(days) => output.push(days),
                Err(err) => {
                    output.push(0);
                    return Err(err);
                }
            }
            Ok(())
        })(val, ctx)
    }
}

/// The local dates of the timestamps in `domain`, or `None` when one of them may fail.
fn timestamp_domain_to_date_domain(
    ctx: &FunctionContext,
    domain: &SimpleDomain<i64>,
) -> Option<SimpleDomain<i32>> {
    if !wall_clock_is_monotonic(&ctx.tz, domain.min, domain.max) {
        return None;
    }
    Some(SimpleDomain {
        min: timestamp_to_date_days(domain.min, &ctx.tz).ok()?,
        max: timestamp_to_date_days(domain.max, &ctx.tz).ok()?,
    })
}

fn register_timestamp_to_date_with_timezone(registry: &mut FunctionRegistry) {
    register_timestamp_with_timezone::<DateType, _, _>(
        registry,
        "to_date",
        |tz, domain| {
            if !wall_clock_is_monotonic(tz, domain.min, domain.max) {
                return FunctionDomain::MayThrow;
            }
            let (Ok(min), Ok(max)) = (
                timestamp_to_date_days(domain.min, tz),
                timestamp_to_date_days(domain.max, tz),
            ) else {
                return FunctionDomain::MayThrow;
            };
            FunctionDomain::Domain(SimpleDomain { min, max })
        },
        timestamp_to_date_days,
    );
}

fn timestamp_to_date_days(value: i64, tz: &Tz) -> Result<i32, String> {
    let components = components_from_timestamp(value, tz);
    days_from_components(components.year, components.month, components.day)
}

fn days_from_components(year: i32, month: u8, day: u8) -> Result<i32, String> {
    let days = civil_date_to_days(i64::from(year), month, day);
    let days = i64::try_from(days)
        .map_err(|_| "Invalid date: local date is out of civil range".to_string())?;
    check_date(days)
}

fn register_timestamp_tz_to_date(registry: &mut FunctionRegistry) {
    registry.register_passthrough_nullable_1_arg::<TimestampTzType, DateType, _>(
        "to_date",
        // TIMESTAMP_TZ ordering only bounds UTC instants, not their per-row
        // offsets. Endpoint dates cannot rule out a local-date overflow.
        |_, _| FunctionDomain::MayThrow,
        eval_timestamp_tz_to_date,
    );
    registry.register_combine_nullable_1_arg::<TimestampTzType, DateType, _, _>(
        "try_to_date",
        |_, _| FunctionDomain::Full,
        error_to_null(eval_timestamp_tz_to_date),
    );

    fn eval_timestamp_tz_to_date(
        val: Value<TimestampTzType>,
        ctx: &mut EvalContext,
    ) -> Value<DateType> {
        try_vectorize_with_builder_1_arg::<TimestampTzType, DateType, _>(|val, output, _| {
            match calc_timestamp_tz_to_date(val) {
                Ok(i) => {
                    output.push(i);
                }
                Err(err) => {
                    output.push(0);
                    return Err(err);
                }
            }
            Ok(())
        })(val, ctx)
    }

    fn calc_timestamp_tz_to_date(val: timestamp_tz) -> Result<i32, String> {
        // `timestamp_tz_components_via_lut` resolves the local calendar over
        // Databend's whole timestamp range, so a failure here means the stored
        // offset or instant is itself invalid rather than merely unusual.
        let components = timestamp_tz_components_via_lut(val)
            .ok_or_else(|| "Invalid date: timestamp timezone value is out of range".to_string())?;
        days_from_components(components.year, components.month, components.day)
    }
}

/// The dates of the numbers in `domain`: a number out of the date range becomes the minimum.
fn int64_domain_to_date_domain(domain: &SimpleDomain<i64>) -> SimpleDomain<i32> {
    let (mut result, overflowing) = domain.overflow_cast_with_minmax(DATE_MIN, DATE_MAX);
    if overflowing {
        result.min = DATE_MIN;
        if domain.max < DATE_MIN as i64 || domain.min > DATE_MAX as i64 {
            result.max = DATE_MIN;
        }
    }
    result
}

fn register_number_to_date(registry: &mut FunctionRegistry) {
    registry.register_passthrough_nullable_1_arg::<Int64Type, DateType, _>(
        "to_date",
        |_, domain| FunctionDomain::Domain(int64_domain_to_date_domain(domain)),
        eval_number_to_date,
    );
    registry.register_combine_nullable_1_arg::<Int64Type, DateType, _, _>(
        "try_to_date",
        |_, domain| {
            let (domain, overflowing) = domain.overflow_cast_with_minmax(DATE_MIN, DATE_MAX);
            if overflowing {
                FunctionDomain::Full
            } else {
                FunctionDomain::Domain(NullableDomain {
                    has_null: false,
                    value: Some(Box::new(domain)),
                })
            }
        },
        error_to_null(eval_number_to_date),
    );

    fn eval_number_to_date(val: Value<Int64Type>, ctx: &mut EvalContext) -> Value<DateType> {
        vectorize_with_builder_1_arg::<Int64Type, DateType>(|val, output, _| {
            output.push(clamp_date(val));
        })(val, ctx)
    }
}

fn normalize_date_parts(year: i64, month: i64, day: i64) -> Result<NaiveDate, String> {
    // Constructors validate calendar input years independently of the UTC
    // bounds applied after timezone resolution.
    let year =
        i32::try_from(year).map_err(|_| "Invalid date: input year out of range".to_string())?;
    check_input_year(year).map_err(|err| err.message())?;
    let year = i64::from(year);
    let month_offset = month
        .checked_sub(1)
        .ok_or_else(|| format!("Date parts out of bounds: year={year}, month={month}"))?;
    let total_months = year
        .checked_mul(MONTHS_PER_YEAR)
        .and_then(|value| value.checked_add(month_offset))
        .ok_or_else(|| format!("Date parts out of bounds: year={year}, month={month}"))?;
    let norm_year = i32::try_from(total_months.div_euclid(MONTHS_PER_YEAR))
        .map_err(|_| format!("Year out of bounds: {year}"))?;
    let norm_month = (total_months.rem_euclid(MONTHS_PER_YEAR) + 1) as u32;
    let base = NaiveDate::from_ymd_opt(norm_year, norm_month, 1)
        .ok_or_else(|| format!("Invalid date: year={year}, month={month}, day={day}"))?;
    let day_offset = day
        .checked_sub(1)
        .ok_or_else(|| format!("Day value out of bounds: {day}"))?;
    let duration = TimeDelta::try_days(day_offset)
        .ok_or_else(|| format!("Invalid date: day value out of bounds: {day}"))?;
    let date = base
        .checked_add_signed(duration)
        .ok_or_else(|| format!("Date out of range: year={year}, month={month}, day={day}"))?;
    check_input_year(date.year()).map_err(|err| err.message())?;
    Ok(date)
}

fn duration_from_time_parts(
    hour: i64,
    minute: i64,
    second: i64,
    nanosecond: i64,
) -> Result<TimeDelta, String> {
    let hour_duration = TimeDelta::try_hours(hour).ok_or_else(|| {
        ErrorCode::BadArguments("Timestamp hour component is out of range").to_string()
    })?;
    let minute_duration = TimeDelta::try_minutes(minute).ok_or_else(|| {
        ErrorCode::BadArguments("Timestamp minute component is out of range").to_string()
    })?;
    let second_duration = TimeDelta::try_seconds(second)
        .ok_or_else(|| "Invalid date: timestamp second component is out of range".to_string())?;
    let nano_duration = TimeDelta::nanoseconds(nanosecond);

    hour_duration
        .checked_add(&minute_duration)
        .and_then(|duration| duration.checked_add(&second_duration))
        .and_then(|duration| duration.checked_add(&nano_duration))
        .ok_or_else(|| ErrorCode::BadArguments("Timestamp components overflow").to_string())
}

fn validate_timestamp_bounds(utc_micros: i64) -> Result<i64, String> {
    if (TIMESTAMP_MIN..=TIMESTAMP_MAX).contains(&utc_micros) {
        Ok(utc_micros)
    } else {
        Err(ErrorCode::BadArguments(format!("Timestamp out of range: {utc_micros}")).to_string())
    }
}

fn timestamp_from_parts_to_micros(
    year: i64,
    month: i64,
    day: i64,
    hour: i64,
    minute: i64,
    second: i64,
    nanosecond: i64,
    tz: &Tz,
) -> Result<i64, String> {
    let base_date = normalize_date_parts(year, month, day).map_err(|e| {
        ErrorCode::BadArguments(format!("Cannot construct timestamp: {e}")).to_string()
    })?;
    let duration = duration_from_time_parts(hour, minute, second, nanosecond)?;
    let local_dt = base_date
        .and_hms_opt(0, 0, 0)
        .and_then(|datetime| datetime.checked_add_signed(duration))
        .ok_or_else(|| {
            ErrorCode::BadArguments("Cannot construct timestamp: components are out of range")
                .to_string()
        })?;

    check_input_year(local_dt.year()).map_err(|err| err.to_string())?;
    let micros = fast_utc_from_local(
        tz,
        local_dt.year(),
        local_dt.month() as u8,
        local_dt.day() as u8,
        local_dt.hour() as u8,
        local_dt.minute() as u8,
        local_dt.second() as u8,
        local_dt.nanosecond() / 1_000,
    )
    .ok_or_else(|| {
        ErrorCode::BadArguments("Cannot construct timestamp: local time is out of range")
            .to_string()
    })?;
    validate_timestamp_bounds(micros)
}

fn register_date_from_parts(registry: &mut FunctionRegistry) {
    registry.register_aliases("date_from_parts", &["datefromparts"]);

    registry
        .register_passthrough_nullable_3_arg::<Int64Type, Int64Type, Int64Type, DateType, _, _>(
            "date_from_parts",
            |_, _, _, _| FunctionDomain::MayThrow,
            try_vectorize_with_builder_3_arg::<Int64Type, Int64Type, Int64Type, DateType, _>(
                |year, month, day, output, _| {
                    match normalize_date_parts(year, month, day) {
                        Ok(date) => {
                            let days = date
                                .signed_duration_since(
                                    NaiveDate::from_ymd_opt(1970, 1, 1)
                                        .expect("epoch date is valid"),
                                )
                                .num_days();
                            if (i64::from(DATE_MIN)..=i64::from(DATE_MAX)).contains(&days) {
                                output.push(days as i32);
                            } else {
                                output.push(0);
                                return Err(format!("Date out of range: {days}"));
                            }
                        }
                        Err(e) => {
                            output.push(0);
                            return Err(format!("cannot create date from parts: {e}"));
                        }
                    }
                    Ok(())
                },
            ),
        );
}

fn register_timestamp_from_parts(registry: &mut FunctionRegistry) {
    registry.register_aliases("timestamp_from_parts", &["timestampfromparts"]);

    let factory = FunctionFactory::Closure(Box::new(move |_, args_type: &[DataType]| {
        let has_null = args_type.iter().any(|t| t.is_nullable_or_null());
        let int64_type = DataType::Number(NumberDataType::Int64);

        let (sig_args, func): (
            Vec<DataType>,
            fn(&[Value<AnyType>], &mut EvalContext) -> Value<AnyType>,
        ) = match args_type.len() {
            // 6 args: year, month, day, hour, minute, second
            6 => (vec![int64_type; 6], |args, ctx| {
                timestamp_from_parts_fn(args, ctx, false)
            }),

            // 7 args: includes nanosecond
            7 => (vec![int64_type; 7], |args, ctx| {
                timestamp_from_parts_fn(args, ctx, true)
            }),

            _ => return None,
        };

        let signature = FunctionSignature {
            name: "timestamp_from_parts".to_string(),
            args_type: sig_args,
            return_type: DataType::Timestamp,
        };

        Some(Arc::new(Function::with_passthrough_nullable(
            signature,
            FunctionDomain::MayThrow,
            func,
            None,
            has_null,
        )))
    }));

    registry.register_function_factory("timestamp_from_parts", factory);
}

fn register_timestamp_tz_from_parts(registry: &mut FunctionRegistry) {
    registry.register_aliases("timestamp_tz_from_parts", &["timestamptzfromparts"]);

    let factory = FunctionFactory::Closure(Box::new(move |_, args_type: &[DataType]| {
        let has_null = args_type.iter().any(|t| t.is_nullable_or_null());
        let int64_type = DataType::Number(NumberDataType::Int64);

        let (sig_args, func): (
            Vec<DataType>,
            fn(&[Value<AnyType>], &mut EvalContext) -> Value<AnyType>,
        ) = match args_type.len() {
            // 6 args: no nanoseconds, no timezone
            6 => (vec![int64_type; 6], |args, ctx| {
                timestamp_tz_from_parts_fn(args, ctx, false, false)
            }),

            // 7 args: timezone provided
            7 if args_type[6].remove_nullable() == DataType::String => {
                let mut v = vec![int64_type; 6];
                v.push(DataType::String);

                // year, month, day, hour, minute, second, timezone
                (v, |args, ctx| {
                    timestamp_tz_from_parts_fn(args, ctx, false, true)
                })
            }

            // 7 args: nanoseconds
            7 => (vec![int64_type; 7], |args, ctx| {
                timestamp_tz_from_parts_fn(args, ctx, true, false)
            }),

            // 8 args: nanoseconds + timezone
            8 => {
                let mut v = vec![int64_type; 7];
                v.push(DataType::String);

                // year, month, day, hour, minute, second, nanosecond, timezone
                (v, |args, ctx| {
                    timestamp_tz_from_parts_fn(args, ctx, true, true)
                })
            }

            _ => return None,
        };

        let signature = FunctionSignature {
            name: "timestamp_tz_from_parts".to_string(),
            args_type: sig_args,
            return_type: DataType::TimestampTz,
        };

        Some(Arc::new(Function::with_passthrough_nullable(
            signature,
            FunctionDomain::MayThrow,
            func,
            None,
            has_null,
        )))
    }));

    registry.register_function_factory("timestamp_tz_from_parts", factory);
}

fn build_timestamp_parts(
    args: &[Value<AnyType>],
    ctx: &mut EvalContext,
    has_nano: bool,
    has_tz: bool,
) -> (Vec<i64>, Vec<i32>, Option<usize>) {
    let len = args.iter().find_map(|arg| match arg {
        Value::Column(col) => Some(col.len()),
        _ => None,
    });

    let year_arg = args[0].try_downcast::<Int64Type>().unwrap();
    let month_arg = args[1].try_downcast::<Int64Type>().unwrap();
    let day_arg = args[2].try_downcast::<Int64Type>().unwrap();
    let hour_arg = args[3].try_downcast::<Int64Type>().unwrap();
    let minute_arg = args[4].try_downcast::<Int64Type>().unwrap();
    let second_arg = args[5].try_downcast::<Int64Type>().unwrap();

    let nanosecond_arg = if has_nano {
        Some(args[6].try_downcast::<Int64Type>().unwrap())
    } else {
        None
    };

    let tz_arg = if has_tz {
        let idx = if has_nano { 7 } else { 6 };
        Some(args[idx].try_downcast::<StringType>().unwrap())
    } else {
        None
    };

    let size = len.unwrap_or(1);

    let mut ts_values = Vec::with_capacity(size);
    let mut offset_values = Vec::with_capacity(size);

    for idx in 0..size {
        let year = unsafe { year_arg.index_unchecked(idx) };
        let month = unsafe { month_arg.index_unchecked(idx) };
        let day = unsafe { day_arg.index_unchecked(idx) };
        let hour = unsafe { hour_arg.index_unchecked(idx) };
        let minute = unsafe { minute_arg.index_unchecked(idx) };
        let second = unsafe { second_arg.index_unchecked(idx) };

        let nanosecond = nanosecond_arg
            .as_ref()
            .map(|a| unsafe { a.index_unchecked(idx) })
            .unwrap_or(0);

        let tz = if let Some(ref tz_arg) = tz_arg {
            let tz_str = unsafe { tz_arg.index_unchecked(idx) };
            match tz_str.parse::<Tz>() {
                Ok(tz) => tz,
                Err(e) => {
                    ctx.set_output_error(
                        len.is_none(),
                        idx,
                        format_args!("cannot parse timezone: {e}"),
                    );
                    ts_values.push(0);
                    offset_values.push(0);
                    continue;
                }
            }
        } else {
            ctx.func_ctx.tz
        };

        match timestamp_from_parts_to_micros(
            year, month, day, hour, minute, second, nanosecond, &tz,
        ) {
            Ok(utc_micros) => {
                let components = components_from_timestamp(utc_micros, &tz);
                ts_values.push(utc_micros);
                offset_values.push(components.offset_seconds);
            }
            Err(err) => {
                ctx.set_output_error(len.is_none(), idx, err);
                ts_values.push(0);
                offset_values.push(0);
            }
        }
    }

    (ts_values, offset_values, len)
}

fn timestamp_from_parts_fn(
    args: &[Value<AnyType>],
    ctx: &mut EvalContext,
    has_nano: bool,
) -> Value<AnyType> {
    let (ts_values, _, len) = build_timestamp_parts(args, ctx, has_nano, false);

    match len {
        Some(_) => Value::Column(Column::Timestamp(ts_values.into())),
        None => Value::Scalar(Scalar::Timestamp(ts_values[0])),
    }
}

fn timestamp_tz_from_parts_fn(
    args: &[Value<AnyType>],
    ctx: &mut EvalContext,
    has_nano: bool,
    has_tz: bool,
) -> Value<AnyType> {
    let (ts_values, offset_values, len) = build_timestamp_parts(args, ctx, has_nano, has_tz);

    match len {
        Some(_) => {
            let col = Column::TimestampTz(
                ts_values
                    .iter()
                    .zip(offset_values.iter())
                    .map(|(&ts, &off)| timestamp_tz::new(ts, off))
                    .collect(),
            );
            Value::Column(col)
        }
        None => Value::Scalar(Scalar::TimestampTz(timestamp_tz::new(
            ts_values[0],
            offset_values[0],
        ))),
    }
}

#[cfg(test)]
mod convert_timezone_and_arith_tests {
    use chrono_tz::TZ_VARIANTS;
    use chrono_tz::Tz;
    use databend_common_expression::Domain;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::FunctionDomain;
    use databend_common_expression::FunctionRegistry;
    use databend_common_expression::Scalar;
    use databend_common_expression::types::number::SimpleDomain;
    use databend_common_expression::types::string::StringDomain;
    use databend_common_expression::types::timestamp::MICROS_PER_SEC;
    use databend_common_expression::types::timestamp::TIMESTAMP_MAX;
    use databend_common_expression::types::timestamp::TIMESTAMP_MIN;
    use databend_common_timezone::offset_seconds_at;

    use super::MAX_IANA_TZ_OFFSET_MICROS;
    use super::convert_timezone_domain;

    #[test]
    fn test_all_iana_timezones_within_domain_offset_bound() {
        let max_secs = (MAX_IANA_TZ_OFFSET_MICROS / MICROS_PER_SEC) as i32;
        // Sample across winter/summer and historical dates from 1900 to 2099.
        let sample_secs = [
            -2_208_988_800i64, // 1900-01-01
            0,                 // 1970-01-01
            15_724_800,        // 1970-07-02
            1_704_067_200,     // 2024-01-01
            1_719_792_000,     // 2024-07-01
            4_070_908_800,     // 2099-01-01
        ];
        for tz in TZ_VARIANTS {
            for &sec in &sample_secs {
                if let Some(off) = offset_seconds_at(&tz, sec) {
                    assert!(
                        off.abs() <= max_secs,
                        "timezone {tz} offset {off}s exceeds +/-{max_secs}s"
                    );
                }
            }
        }
    }

    #[test]
    fn test_convert_timezone_domain_exact_dst_and_errors() {
        let utc_ctx = FunctionContext {
            tz: Tz::UTC,
            ..Default::default()
        };
        let sp_dom = StringDomain {
            min: "America/Sao_Paulo".to_string(),
            max: Some("America/Sao_Paulo".to_string()),
        };
        // 2026-02-01..2026-02-28 UTC: Brazil has no DST, exact -3h shift.
        let min_ts = 1_769_904_000i64 * MICROS_PER_SEC;
        let max_ts = 1_772_236_800i64 * MICROS_PER_SEC;
        let dom = convert_timezone_domain(&utc_ctx, &sp_dom, &SimpleDomain {
            min: min_ts,
            max: max_ts,
        });
        assert_eq!(
            dom,
            FunctionDomain::Domain(SimpleDomain {
                min: min_ts - 3 * 3600 * MICROS_PER_SEC,
                max: max_ts - 3 * 3600 * MICROS_PER_SEC,
            })
        );

        // Across US DST transition (2025-01-01..2025-07-01): safe widened bound.
        let ny_dom = StringDomain {
            min: "America/New_York".to_string(),
            max: Some("America/New_York".to_string()),
        };
        let jan = 1_735_689_600i64 * MICROS_PER_SEC;
        let jul = 1_751_328_000i64 * MICROS_PER_SEC;
        let dom_dst =
            convert_timezone_domain(&utc_ctx, &ny_dom, &SimpleDomain { min: jan, max: jul });
        match dom_dst {
            FunctionDomain::Domain(d) => {
                // Must cover both EST (-5h) and EDT (-4h).
                assert!(d.min <= jan - 5 * 3600 * MICROS_PER_SEC);
                assert!(d.max >= jul - 4 * 3600 * MICROS_PER_SEC);
                assert!(d.max - d.min <= (jul - jan) + 2 * MAX_IANA_TZ_OFFSET_MICROS);
            }
            other => panic!("expected safe domain across DST, got {other:?}"),
        }

        // Invalid timezone must stay MayThrow.
        let bad_dom = StringDomain {
            min: "Not/A_Timezone".to_string(),
            max: Some("Not/A_Timezone".to_string()),
        };
        assert_eq!(
            convert_timezone_domain(&utc_ctx, &bad_dom, &SimpleDomain {
                min: min_ts,
                max: max_ts,
            }),
            FunctionDomain::MayThrow
        );

        // Non-constant timezone string must stay MayThrow.
        let wide_tz = StringDomain {
            min: "America/New_York".to_string(),
            max: Some("UTC".to_string()),
        };
        assert_eq!(
            convert_timezone_domain(&utc_ctx, &wide_tz, &SimpleDomain {
                min: min_ts,
                max: max_ts,
            }),
            FunctionDomain::MayThrow
        );

        // Overflow near TIMESTAMP_MIN must stay MayThrow.
        assert_eq!(
            convert_timezone_domain(&utc_ctx, &sp_dom, &SimpleDomain {
                min: TIMESTAMP_MIN,
                max: TIMESTAMP_MIN + 1000,
            }),
            FunctionDomain::MayThrow
        );
        // Overflow near TIMESTAMP_MAX with positive offset must stay MayThrow.
        let tokyo_dom = StringDomain {
            min: "Asia/Tokyo".to_string(),
            max: Some("Asia/Tokyo".to_string()),
        };
        assert_eq!(
            convert_timezone_domain(&utc_ctx, &tokyo_dom, &SimpleDomain {
                min: TIMESTAMP_MAX - 1000,
                max: TIMESTAMP_MAX,
            }),
            FunctionDomain::MayThrow
        );
    }

    fn col_expr(
        id: usize,
        ty: databend_common_expression::types::DataType,
    ) -> databend_common_expression::Expr<usize> {
        databend_common_expression::Expr::ColumnRef(databend_common_expression::ColumnRef {
            span: None,
            id,
            data_type: ty,
            display_name: format!("c{id}"),
        })
    }

    #[test]
    fn test_day_and_time_arithmetic_domains() {
        use std::collections::HashMap;

        use databend_common_expression::ConstantFolder;
        use databend_common_expression::types::DataType;
        use databend_common_expression::types::NumberDataType;
        use databend_common_expression::types::number::NumberDomain;

        let mut registry = FunctionRegistry::empty();
        crate::date_arithmetic::register(&mut registry);
        let ctx = FunctionContext::default();

        // add_days(Date, Int64)
        let expr = databend_common_expression::type_check::check_function(
            None,
            "add_days",
            &[],
            vec![
                col_expr(0, DataType::Date),
                col_expr(1, DataType::Number(NumberDataType::Int64)),
            ],
            &registry,
        )
        .unwrap();
        let mut domains = HashMap::new();
        domains.insert(0usize, Domain::Date(SimpleDomain { min: 100, max: 200 }));
        domains.insert(
            1usize,
            Domain::Number(NumberDomain::Int64(SimpleDomain { min: -3, max: 5 })),
        );
        let (_, dom) = ConstantFolder::fold_with_domain(
            std::borrow::Cow::Borrowed(&expr),
            &domains,
            &ctx,
            &registry,
        );
        assert_eq!(dom, Some(Domain::Date(SimpleDomain { min: 97, max: 205 })));

        // subtract_hours(Timestamp, Int64)
        let expr = databend_common_expression::type_check::check_function(
            None,
            "subtract_hours",
            &[],
            vec![
                col_expr(0, DataType::Timestamp),
                col_expr(1, DataType::Number(NumberDataType::Int64)),
            ],
            &registry,
        )
        .unwrap();
        let hour = 3600 * MICROS_PER_SEC;
        let mut domains = HashMap::new();
        domains.insert(
            0usize,
            Domain::Timestamp(SimpleDomain {
                min: 10 * hour,
                max: 20 * hour,
            }),
        );
        domains.insert(
            1usize,
            Domain::Number(NumberDomain::Int64(SimpleDomain { min: 3, max: 3 })),
        );
        let (_, dom) = ConstantFolder::fold_with_domain(
            std::borrow::Cow::Borrowed(&expr),
            &domains,
            &ctx,
            &registry,
        );
        assert_eq!(
            dom,
            Some(Domain::Timestamp(SimpleDomain {
                min: 7 * hour,
                max: 17 * hour,
            }))
        );
    }

    #[test]
    fn test_convert_timezone_vectorized_matches_dst_and_fixed() {
        use databend_common_expression::BlockEntry;
        use databend_common_expression::Constant;
        use databend_common_expression::DataBlock;
        use databend_common_expression::Evaluator;
        use databend_common_expression::Expr;
        use databend_common_expression::types::DataType;

        let mut registry = FunctionRegistry::empty();
        super::register(&mut registry);
        let ctx = FunctionContext {
            tz: Tz::UTC,
            ..Default::default()
        };

        let make_expr = |tz: &str| {
            databend_common_expression::type_check::check_function(
                None,
                "convert_timezone",
                &[],
                vec![
                    Expr::Constant(Constant {
                        span: None,
                        scalar: Scalar::String(tz.to_string()),
                        data_type: DataType::String,
                    }),
                    col_expr(0, DataType::Timestamp),
                ],
                &registry,
            )
            .unwrap()
        };

        // Fixed offset column (America/Sao_Paulo = UTC-3)
        let t0 = 1_769_904_000i64 * MICROS_PER_SEC;
        let t1 = t0 + 86_400 * MICROS_PER_SEC;
        let block = DataBlock::new(
            vec![BlockEntry::Column(
                databend_common_expression::Column::Timestamp(vec![t0, t1].into()),
            )],
            2,
        );
        let evaluator = Evaluator::new(&block, &ctx, &registry);
        let val = evaluator.run(&make_expr("America/Sao_Paulo")).unwrap();
        let out = val.into_column().unwrap().into_timestamp().unwrap();
        assert_eq!(out.as_ref(), &[
            t0 - 3 * 3600 * MICROS_PER_SEC,
            t1 - 3 * 3600 * MICROS_PER_SEC
        ]);

        // DST-crossing column (America/New_York: Jan = UTC-5, Jul = UTC-4)
        let jan = 1_735_689_600i64 * MICROS_PER_SEC;
        let jul = 1_751_328_000i64 * MICROS_PER_SEC;
        let block_dst = DataBlock::new(
            vec![BlockEntry::Column(
                databend_common_expression::Column::Timestamp(vec![jan, jul].into()),
            )],
            2,
        );
        let evaluator = Evaluator::new(&block_dst, &ctx, &registry);
        let val = evaluator.run(&make_expr("America/New_York")).unwrap();
        let out = val.into_column().unwrap().into_timestamp().unwrap();
        assert_eq!(out.as_ref(), &[
            jan - 5 * 3600 * MICROS_PER_SEC,
            jul - 4 * 3600 * MICROS_PER_SEC
        ]);
    }
}
