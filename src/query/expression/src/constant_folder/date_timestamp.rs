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

use chrono::Datelike;
use chrono_tz::Tz;
use databend_common_timezone::fast_utc_from_local;

use super::ConstantFolder;
use super::FoldResult;
use crate::ColumnIndex;
use crate::Scalar;
use crate::expression::Cast;
use crate::expression::Constant;
use crate::expression::Expr;
use crate::expression::FunctionCall;
use crate::type_check::check_function;
use crate::types::DataType;
use crate::types::date::DATE_MAX;
use crate::types::date::DATE_MIN;
use crate::types::date::date_from_days;
use crate::types::timestamp::check_timestamp;

const MICROS_PER_DAY: i64 = 86_400_000_000;

enum NarrowedDateCmp {
    /// Equivalent to `op(date_expr, Date(days))`.
    Compare { op: &'static str, days: i32 },
    /// Constant boolean result for every non-NULL `Date` value.
    Always(bool),
}

impl<Index: ColumnIndex> ConstantFolder<'_, Index> {
    /// Rewrite `CAST(date_expr AS Timestamp) <op> Timestamp_const` (or the flipped
    /// operand order) into an equivalent `Date` comparison in the session time zone.
    ///
    /// Eliminates per-row `Date -> Timestamp` timezone conversions, unlocks encoded
    /// `Date` comparison fast paths, and lets range constraints / selectivity / block
    /// pruning operate directly on `Date` bounds.
    pub(super) fn try_rewrite_date_timestamp_comparison<'e>(
        &self,
        call: &FunctionCall<Index>,
        args_expr: &[FoldResult<'e, Index>],
    ) -> Option<Expr<Index>> {
        let [lhs, rhs] = args_expr else {
            return None;
        };
        let op = call.function.signature.name.as_str();
        if !matches!(op, "eq" | "noteq" | "lt" | "lte" | "gt" | "gte") {
            return None;
        }

        let (inner, ts, op) = if let (Some(inner), Some(ts)) = (
            date_cast_to_timestamp(lhs.as_ref()),
            timestamp_constant(rhs.as_ref()),
        ) {
            (inner, ts, op)
        } else if let (Some(ts), Some(inner)) = (
            timestamp_constant(lhs.as_ref()),
            date_cast_to_timestamp(rhs.as_ref()),
        ) {
            (inner, ts, flip_comparison_op(op))
        } else {
            return None;
        };

        let narrowed = narrow_date_timestamp_comparison(op, ts, &self.func_ctx.tz)?;
        match narrowed {
            NarrowedDateCmp::Always(value) => {
                // Only fold away `inner` when it is a non-nullable column reference:
                // a nullable input yields NULL on NULL rows, and a general expression
                // may throw errors that must not be dropped.
                if inner.data_type().is_nullable() || !matches!(inner, Expr::ColumnRef(_)) {
                    return None;
                }
                Some(Expr::Constant(Constant {
                    span: call.span,
                    scalar: Scalar::Boolean(value),
                    data_type: call.return_type.clone(),
                }))
            }
            NarrowedDateCmp::Compare { op, days } => {
                let const_type =
                    if call.return_type.is_nullable() && !inner.data_type().is_nullable() {
                        DataType::Date.wrap_nullable()
                    } else {
                        DataType::Date
                    };
                let date_const = Expr::Constant(Constant {
                    span: None,
                    scalar: Scalar::Date(days),
                    data_type: const_type,
                });
                let rewritten = check_function(
                    call.span,
                    op,
                    call.id.params(),
                    vec![inner.clone(), date_const],
                    self.fn_registry,
                )
                .ok()?;
                (rewritten.data_type() == &call.return_type).then_some(rewritten)
            }
        }
    }
}

/// Extract `inner` from a non-try `CAST(inner AS Timestamp [NULL])` where `inner` is
/// `Date [NULL]` and the cast cannot fail on NULL (i.e. not `Date NULL -> Timestamp`).
fn date_cast_to_timestamp<Index: ColumnIndex>(expr: &Expr<Index>) -> Option<&Expr<Index>> {
    let Expr::Cast(Cast {
        is_try: false,
        expr: inner,
        dest_type,
        ..
    }) = expr
    else {
        return None;
    };
    let src_type = inner.data_type();
    if src_type.remove_nullable() != DataType::Date
        || dest_type.remove_nullable() != DataType::Timestamp
    {
        return None;
    }
    // `Date NULL -> Timestamp` rejects NULL rows at runtime; do not drop that error.
    if src_type.is_nullable() && !dest_type.is_nullable() {
        return None;
    }
    Some(inner.as_ref())
}

/// Extract a non-NULL `Timestamp` constant, including one wrapped in a non-try
/// `Timestamp -> Timestamp NULL` cast.
fn timestamp_constant<Index: ColumnIndex>(expr: &Expr<Index>) -> Option<i64> {
    match expr {
        Expr::Constant(Constant {
            scalar: Scalar::Timestamp(ts),
            ..
        }) => Some(*ts),
        Expr::Cast(Cast {
            is_try: false,
            expr: inner,
            dest_type,
            ..
        }) if dest_type.remove_nullable() == DataType::Timestamp => match inner.as_ref() {
            Expr::Constant(Constant {
                scalar: Scalar::Timestamp(ts),
                ..
            }) => Some(*ts),
            _ => None,
        },
        _ => None,
    }
}

fn flip_comparison_op(op: &str) -> &'static str {
    match op {
        "lt" => "gt",
        "lte" => "gte",
        "gt" => "lt",
        "gte" => "lte",
        "eq" => "eq",
        "noteq" => "noteq",
        _ => unreachable!(),
    }
}

/// Mirrors `calc_date_to_timestamp` in `databend-common-functions`: local midnight of
/// `days` in `tz`, resolved via `LocalTimeResolution::Compatible` and range-checked.
fn date_to_timestamp_in_tz(days: i32, tz: &Tz) -> Option<i64> {
    let local_date = date_from_days(days);
    let ts = fast_utc_from_local(
        tz,
        local_date.year(),
        local_date.month() as u8,
        local_date.day() as u8,
        0,
        0,
        0,
        0,
    )?;
    check_timestamp(ts).ok()
}

/// Narrow `date_to_timestamp_in_tz(d, tz) <op> ts` over `d in [DATE_MIN, DATE_MAX]`.
fn narrow_date_timestamp_comparison(op: &str, ts: i64, tz: &Tz) -> Option<NarrowedDateCmp> {
    let ts_min = date_to_timestamp_in_tz(DATE_MIN, tz)?;
    let ts_max = date_to_timestamp_in_tz(DATE_MAX, tz)?;

    if ts < ts_min {
        // Every valid `Date` maps to a timestamp strictly greater than `ts`.
        return Some(match op {
            "lt" | "lte" => NarrowedDateCmp::Compare {
                op: "lt",
                days: DATE_MIN,
            },
            "gt" | "gte" => NarrowedDateCmp::Compare {
                op: "gte",
                days: DATE_MIN,
            },
            "eq" => NarrowedDateCmp::Always(false),
            "noteq" => NarrowedDateCmp::Always(true),
            _ => return None,
        });
    }

    if ts > ts_max {
        // Every valid `Date` maps to a timestamp strictly less than `ts`.
        return Some(match op {
            "lt" | "lte" => NarrowedDateCmp::Compare {
                op: "lte",
                days: DATE_MAX,
            },
            "gt" | "gte" => NarrowedDateCmp::Compare {
                op: "gt",
                days: DATE_MAX,
            },
            "eq" => NarrowedDateCmp::Always(false),
            "noteq" => NarrowedDateCmp::Always(true),
            _ => return None,
        });
    }

    // All IANA offsets lie well within +/-24h, so `approx +/- 2` days always brackets `ts`.
    let approx = ts
        .div_euclid(MICROS_PER_DAY)
        .clamp(i64::from(DATE_MIN), i64::from(DATE_MAX)) as i32;
    let mut lo = approx.saturating_sub(2).max(DATE_MIN);
    let mut hi = approx.saturating_add(2).min(DATE_MAX);

    // Widen defensively if an extreme historical offset ever exceeds 2 days.
    while lo > DATE_MIN && date_to_timestamp_in_tz(lo, tz)? > ts {
        lo = lo.saturating_sub(2).max(DATE_MIN);
    }
    while hi < DATE_MAX && date_to_timestamp_in_tz(hi, tz)? < ts {
        hi = hi.saturating_add(2).min(DATE_MAX);
    }

    // Scan the small bracket (typically 5 days), verifying local monotonicity and finding
    // `first_ge = min { d : f(d) >= ts }` and `last_le = max { d : f(d) <= ts }`.
    let mut prev_ts: Option<i64> = None;
    let mut first_ge: Option<i32> = None;
    let mut last_le: Option<i32> = None;
    for d in lo..=hi {
        let cur_ts = date_to_timestamp_in_tz(d, tz)?;
        if let Some(prev) = prev_ts
            && cur_ts < prev
        {
            return None;
        }
        prev_ts = Some(cur_ts);
        if first_ge.is_none() && cur_ts >= ts {
            first_ge = Some(d);
        }
        if cur_ts <= ts {
            last_le = Some(d);
        }
    }

    let (first_ge, last_le) = (first_ge?, last_le?);
    match op {
        "lt" => Some(NarrowedDateCmp::Compare {
            op: "lt",
            days: first_ge,
        }),
        "gte" => Some(NarrowedDateCmp::Compare {
            op: "gte",
            days: first_ge,
        }),
        "lte" => Some(NarrowedDateCmp::Compare {
            op: "lte",
            days: last_le,
        }),
        "gt" => Some(NarrowedDateCmp::Compare {
            op: "gt",
            days: last_le,
        }),
        "eq" => {
            if first_ge == last_le {
                Some(NarrowedDateCmp::Compare {
                    op: "eq",
                    days: first_ge,
                })
            } else if first_ge > last_le {
                Some(NarrowedDateCmp::Always(false))
            } else {
                // Multiple distinct dates map to the same instant (e.g. a 24h
                // International Date Line forward jump such as Pacific/Apia 2011-12-30).
                None
            }
        }
        "noteq" => {
            if first_ge == last_le {
                Some(NarrowedDateCmp::Compare {
                    op: "noteq",
                    days: first_ge,
                })
            } else if first_ge > last_le {
                Some(NarrowedDateCmp::Always(true))
            } else {
                None
            }
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;
    use chrono_tz::TZ_VARIANTS;

    use super::*;

    fn ymd(y: i32, m: u32, d: u32) -> i32 {
        NaiveDate::from_ymd_opt(y, m, d)
            .unwrap()
            .signed_duration_since(NaiveDate::from_ymd_opt(1970, 1, 1).unwrap())
            .num_days() as i32
    }

    fn eval_narrowed(narrowed: &NarrowedDateCmp, d: i32) -> bool {
        match *narrowed {
            NarrowedDateCmp::Always(v) => v,
            NarrowedDateCmp::Compare { op, days } => match op {
                "lt" => d < days,
                "lte" => d <= days,
                "gt" => d > days,
                "gte" => d >= days,
                "eq" => d == days,
                "noteq" => d != days,
                _ => unreachable!(),
            },
        }
    }

    fn eval_direct(op: &str, d: i32, ts: i64, tz: &Tz) -> bool {
        let f_d = date_to_timestamp_in_tz(d, tz).unwrap();
        match op {
            "lt" => f_d < ts,
            "lte" => f_d <= ts,
            "gt" => f_d > ts,
            "gte" => f_d >= ts,
            "eq" => f_d == ts,
            "noteq" => f_d != ts,
            _ => unreachable!(),
        }
    }

    #[test]
    fn test_all_iana_timezones_endpoints_succeed() {
        for tz in TZ_VARIANTS {
            let min_ts = date_to_timestamp_in_tz(DATE_MIN, &tz);
            let max_ts = date_to_timestamp_in_tz(DATE_MAX, &tz);
            assert!(min_ts.is_some(), "DATE_MIN failed for {tz}");
            assert!(max_ts.is_some(), "DATE_MAX failed for {tz}");
            assert!(
                min_ts.unwrap() < max_ts.unwrap(),
                "non-ordered bounds for {tz}"
            );
        }
    }

    #[test]
    fn test_narrow_exact_equivalence_across_timezones_and_transitions() {
        let cases: &[(&str, Tz, i32, i32)] = &[
            ("utc_1995", Tz::UTC, ymd(1994, 12, 29), ymd(1995, 1, 3)),
            (
                "shanghai_1995",
                Tz::Asia__Shanghai,
                ymd(1994, 12, 29),
                ymd(1995, 1, 3),
            ),
            // Asia/Shanghai skipped 1947-04-15 00:00:00 -> 01:00:00.
            (
                "shanghai_midnight_gap",
                Tz::Asia__Shanghai,
                ymd(1947, 4, 13),
                ymd(1947, 4, 17),
            ),
            // America/Sao_Paulo DST midnight transitions.
            (
                "sao_paulo_dst",
                Tz::America__Sao_Paulo,
                ymd(2018, 11, 2),
                ymd(2018, 11, 6),
            ),
            // America/New_York DST spring-forward / fall-back.
            (
                "ny_dst",
                Tz::America__New_York,
                ymd(2024, 3, 8),
                ymd(2024, 3, 12),
            ),
            // Pacific/Apia skipped 2011-12-30 entirely (24h jump).
            (
                "apia_skipped_day",
                Tz::Pacific__Apia,
                ymd(2011, 12, 28),
                ymd(2012, 1, 2),
            ),
            // Pacific/Kwajalein skipped 1993-08-20 (24h jump).
            (
                "kwajalein_skipped_day",
                Tz::Pacific__Kwajalein,
                ymd(1993, 8, 18),
                ymd(1993, 8, 23),
            ),
        ];

        for &(label, tz, start_d, end_d) in cases {
            // Probe timestamps at every midnight, +-1us, and +12h across the window.
            let mut probe_ts = Vec::new();
            for d in start_d..=end_d {
                let t = date_to_timestamp_in_tz(d, &tz).unwrap();
                probe_ts.push(t - 1);
                probe_ts.push(t);
                probe_ts.push(t + 1);
                probe_ts.push(t + 12 * 3600 * 1_000_000);
            }
            for ts in probe_ts {
                for op in ["lt", "lte", "gt", "gte", "eq", "noteq"] {
                    let narrowed = narrow_date_timestamp_comparison(op, ts, &tz);
                    if let Some(narrowed) = narrowed {
                        for d in (start_d - 2)..=(end_d + 2) {
                            assert_eq!(
                                eval_narrowed(&narrowed, d),
                                eval_direct(op, d, ts, &tz),
                                "{label} tz={tz} op={op} ts={ts} d={d}"
                            );
                        }
                    } else {
                        // Only `eq`/`noteq` on a multi-date collision (24h skipped day) may decline.
                        assert!(
                            matches!(op, "eq" | "noteq"),
                            "inequality unexpectedly declined: {label} op={op} ts={ts}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn test_narrow_extreme_timestamps() {
        use crate::types::timestamp::TIMESTAMP_MAX;
        use crate::types::timestamp::TIMESTAMP_MIN;

        for tz in [Tz::UTC, Tz::Asia__Shanghai, Tz::America__New_York] {
            for ts in [TIMESTAMP_MIN, TIMESTAMP_MAX] {
                for op in ["lt", "lte", "gt", "gte", "eq", "noteq"] {
                    let narrowed = narrow_date_timestamp_comparison(op, ts, &tz).unwrap();
                    for d in [DATE_MIN, DATE_MIN + 1, 0, DATE_MAX - 1, DATE_MAX] {
                        assert_eq!(
                            eval_narrowed(&narrowed, d),
                            eval_direct(op, d, ts, &tz),
                            "extreme tz={tz} op={op} ts={ts} d={d}"
                        );
                    }
                }
            }
        }
    }
}
