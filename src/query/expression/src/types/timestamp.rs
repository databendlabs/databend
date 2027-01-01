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

use std::cmp::Ordering;
use std::fmt::Display;
use std::io::Cursor;

use chrono::DateTime;
use chrono::Datelike;
use chrono::Utc;
use chrono_tz::Tz;
use databend_common_column::buffer::Buffer;
use databend_common_exception::ErrorCode;
use databend_common_io::cursor_ext::BufferReadDateTimeExt;
use databend_common_io::cursor_ext::DateTimeResType;
use databend_common_io::cursor_ext::ReadBytesExt;
pub use databend_common_io::datetime::check_timezone_offset;
use databend_common_timezone::fast_utc_from_local;
use num_traits::AsPrimitive;

use super::ArgType;
use super::DataType;
use super::SimpleType;
use super::SimpleValueType;
use super::date::date_from_days;
use super::number::SimpleDomain;
use crate::ColumnBuilder;
use crate::ScalarRef;
use crate::property::Domain;
use crate::values::Column;
use crate::values::Scalar;

pub const TIMESTAMP_FORMAT: &str = "%Y-%m-%d %H:%M:%S%.6f";
/// SQL TIMESTAMP and TIMESTAMP_TZ bounds, in UTC microseconds since 1970-01-01.
/// One extra UTC day preserves local year-1 midnight after timezone resolution,
/// including historical offsets. The upper bound and existing overflow policies
/// are unchanged. Text parsing validates the final UTC instant rather than its
/// local calendar year; SQL DATE retains its own, narrower bounds.
/// 0000-12-31 00:00:00.000000 UTC
pub const TIMESTAMP_MIN: i64 = -62_135_683_200_000_000;
/// 9999-12-31 23:59:59.999999 UTC
pub const TIMESTAMP_MAX: i64 = 253_402_300_799_999_999;

pub const MICROS_PER_SEC: i64 = 1_000_000;
pub const MICROS_PER_MILLI: i64 = 1_000;

/// Clamp to the SQL UTC bounds before converting for display.
/// Chrono has room for local year 0/10000 at these boundaries.
pub fn timestamp_from_micros(micros: impl AsPrimitive<i64>, tz: &Tz) -> DateTime<Tz> {
    let micros = micros.as_().clamp(TIMESTAMP_MIN, TIMESTAMP_MAX);
    let seconds = micros.div_euclid(MICROS_PER_SEC);
    let subsec = micros.rem_euclid(MICROS_PER_SEC) as u32;
    DateTime::<Utc>::from_timestamp(seconds, subsec * 1_000)
        .expect("clamped timestamp is inside the chrono range")
        .with_timezone(tz)
}

pub const PRECISION_MICRO: u8 = 6;
pub const PRECISION_MILLI: u8 = 3;
pub const PRECISION_SEC: u8 = 0;

/// Preserve the legacy conversion policy: either bound overflow maps to TIMESTAMP_MIN.
#[inline]
pub fn clamp_timestamp(micros: &mut i64) {
    if !(TIMESTAMP_MIN..=TIMESTAMP_MAX).contains(micros) {
        *micros = TIMESTAMP_MIN;
    }
}

/// Validate the final SQL instant, not its local calendar year.
#[inline]
pub fn check_timestamp(micros: i64) -> Result<i64, String> {
    if (TIMESTAMP_MIN..=TIMESTAMP_MAX).contains(&micros) {
        Ok(micros)
    } else {
        Err("Invalid date: timestamp is out of range [0000-12-31, 9999-12-31] UTC".to_string())
    }
}

/// Midnight of a calendar date, as microseconds since the epoch.
///
/// Midnight does not exist on every date: `Asia/Shanghai` skipped
/// 1947-04-15 00:00:00 when DST began. Those cases follow the shared timezone
/// policy and move forward to the first instant that does exist.
pub fn calc_date_to_timestamp(val: i32, tz: &Tz) -> Result<i64, String> {
    let local_date = date_from_days(val);
    let year = local_date.year();
    let month = local_date.month() as u8;
    let day = local_date.day() as u8;

    let timestamp = fast_utc_from_local(tz, year, month, day, 0, 0, 0, 0).ok_or_else(|| {
        format!("Failed to convert date {local_date} to a timestamp in timezone {tz}")
    })?;
    check_timestamp(timestamp)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoreTimestamp;

pub type TimestampType = SimpleValueType<CoreTimestamp>;

impl SimpleType for CoreTimestamp {
    type Scalar = i64;
    type Domain = SimpleDomain<i64>;

    fn downcast_scalar(scalar: &ScalarRef) -> Option<Self::Scalar> {
        match scalar {
            ScalarRef::Timestamp(scalar) => Some(*scalar),
            _ => None,
        }
    }

    fn downcast_column(col: &Column) -> Option<Buffer<Self::Scalar>> {
        match col {
            Column::Timestamp(column) => Some(column.clone()),
            _ => None,
        }
    }

    #[inline]
    fn from_for_raw(raw: i128) -> Self::Scalar {
        raw as i64
    }

    fn downcast_domain(domain: &Domain) -> Option<Self::Domain> {
        domain.as_timestamp().cloned()
    }

    fn downcast_builder(builder: &mut ColumnBuilder) -> Option<&mut Vec<Self::Scalar>> {
        match builder {
            ColumnBuilder::Timestamp(builder) => Some(builder),
            _ => None,
        }
    }

    fn downcast_owned_builder(builder: ColumnBuilder) -> Option<Vec<Self::Scalar>> {
        match builder {
            ColumnBuilder::Timestamp(builder) => Some(builder),
            _ => None,
        }
    }

    fn upcast_column_builder(
        builder: Vec<Self::Scalar>,
        data_type: &DataType,
    ) -> Option<ColumnBuilder> {
        debug_assert!(data_type.is_timestamp());
        Some(ColumnBuilder::Timestamp(builder))
    }

    fn upcast_scalar(scalar: Self::Scalar, data_type: &DataType) -> Scalar {
        debug_assert!(data_type.is_timestamp());
        Scalar::Timestamp(scalar)
    }

    fn upcast_column(col: Buffer<Self::Scalar>, data_type: &DataType) -> Column {
        debug_assert!(data_type.is_timestamp());
        Column::Timestamp(col)
    }

    fn upcast_domain(domain: Self::Domain, data_type: &DataType) -> Domain {
        debug_assert!(data_type.is_timestamp());
        Domain::Timestamp(domain)
    }

    fn compare(lhs: &Self::Scalar, rhs: &Self::Scalar) -> Ordering {
        lhs.cmp(rhs)
    }

    #[inline(always)]
    fn greater_than(left: &Self::Scalar, right: &Self::Scalar) -> bool {
        left > right
    }

    #[inline(always)]
    fn less_than(left: &Self::Scalar, right: &Self::Scalar) -> bool {
        left < right
    }

    #[inline(always)]
    fn greater_than_equal(left: &Self::Scalar, right: &Self::Scalar) -> bool {
        left >= right
    }

    #[inline(always)]
    fn less_than_equal(left: &Self::Scalar, right: &Self::Scalar) -> bool {
        left <= right
    }
}

impl ArgType for TimestampType {
    fn data_type() -> DataType {
        DataType::Timestamp
    }

    fn full_domain() -> Self::Domain {
        SimpleDomain {
            min: TIMESTAMP_MIN,
            max: TIMESTAMP_MAX,
        }
    }
}

pub fn microseconds_to_seconds(micros: i64) -> i64 {
    micros / MICROS_PER_SEC
}

pub fn microseconds_to_days(micros: i64) -> i32 {
    (microseconds_to_seconds(micros) / 24 / 3600) as i32
}

#[inline]
pub fn string_to_timestamp(
    ts_str: impl AsRef<[u8]>,
    tz: &Tz,
) -> databend_common_exception::Result<i64> {
    let raw = std::str::from_utf8(ts_str.as_ref()).unwrap();
    let mut reader = Cursor::new(raw.as_bytes());
    match reader.read_timestamp_text(tz) {
        Ok(DateTimeResType::Datetime(micros)) => {
            if reader.must_eof().is_err() {
                Err(ErrorCode::BadArguments("unexpected argument"))
            } else {
                check_timestamp(micros).map_err(ErrorCode::BadArguments)
            }
        }
        Ok(DateTimeResType::Date(_)) => Err(ErrorCode::BadArguments("unexpected argument")),
        Err(e) => match e.code() {
            ErrorCode::BAD_BYTES | ErrorCode::INVALID_TIMEZONE => Err(e),
            _ => Err(ErrorCode::BadArguments("unexpected argument")),
        },
    }
}

#[inline]
pub fn timestamp_to_string(ts: i64, tz: &Tz) -> impl Display {
    timestamp_from_micros(ts, tz).format(TIMESTAMP_FORMAT)
}

/// Render a microsecond-precision UTC timestamp in RFC 3339 format.
#[inline]
pub fn timestamp_to_rfc3339_utc(ts: i64) -> String {
    timestamp_from_micros(ts, &Tz::UTC)
        .format("%Y-%m-%dT%H:%M:%S%.6fZ")
        .to_string()
}
