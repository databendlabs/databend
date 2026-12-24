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

//! Canonical PostgreSQL/Oracle-to-strftime format translation and strftime instant classification.

use chrono::format::Fixed;
use chrono::format::Item;
use chrono::format::Numeric;
use chrono::format::StrftimeItems;

// Sorted by descending token length so longer patterns (`YYYY`, `TZH:TZM`, `%:::z`) match
// before prefixes (`YY`, `TZH`), and `%`-prefixed tokens prevent case-insensitive tokens
// from matching inside existing strftime specifiers (`%Y`, `%m`).
const PG_STRFTIME_MAPPINGS: &[(&str, &str)] = &[
    ("TZH:TZM", "%z"),
    ("TZHTZM", "%z"),
    ("%:::z", "%:::z"),
    ("YYYY", "%Y"),
    ("MMMM", "%B"),
    ("HH24", "%H"),
    ("HH12", "%I"),
    ("UUUU", "%G"),
    ("MON", "%b"),
    ("TZH", "%:::z"),
    ("YY", "%y"),
    ("MM", "%m"),
    ("DD", "%d"),
    ("DY", "%a"),
    ("AM", "%p"),
    ("PM", "%p"),
    ("MI", "%M"),
    ("SS", "%S"),
    ("FF", "%f"),
    ("%Y", "%Y"),
    ("%y", "%y"),
    ("%B", "%B"),
    ("%b", "%b"),
    ("%m", "%m"),
    ("%d", "%d"),
    ("%a", "%a"),
    ("%H", "%H"),
    ("%I", "%I"),
    ("%p", "%p"),
    ("%M", "%M"),
    ("%S", "%S"),
    ("%f", "%f"),
    ("%G", "%G"),
    ("%z", "%z"),
];

fn is_word_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

/// Converts PostgreSQL / Oracle date-format specifiers to `chrono` strftime specifiers.
pub fn pg_format_to_strftime(fmt: &str) -> String {
    let mut out = String::with_capacity(fmt.len() + 8);
    let mut idx = 0;
    while idx < fmt.len() {
        let rem = &fmt[idx..];
        let matched = PG_STRFTIME_MAPPINGS.iter().find(|&&(key, _)| {
            let Some(head) = rem.get(..key.len()) else {
                return false;
            };
            let eq = if key.starts_with('%') {
                head == key
            } else {
                head.eq_ignore_ascii_case(key)
            };
            if !eq {
                return false;
            }
            if key == "MON" {
                let prev_word = fmt[..idx].chars().next_back().is_some_and(is_word_char);
                let next_word = rem[key.len()..].chars().next().is_some_and(is_word_char);
                return !prev_word && !next_word;
            }
            true
        });

        if let Some(&(key, val)) = matched {
            out.push_str(val);
            idx += key.len();
        } else {
            let ch = rem.chars().next().unwrap();
            out.push(ch);
            idx += ch.len_utf8();
        }
    }
    out
}

/// Whether `format` resolves to an unambiguous UTC instant without consulting session `tz`
/// (either a pure `%s` Unix timestamp or civil/time fields accompanied by an explicit offset).
pub fn strftime_carries_explicit_instant(format: &str) -> bool {
    let (mut has_unix_ts, mut has_tz_offset, mut has_civil_or_time) = (false, false, false);
    for item in StrftimeItems::new(format) {
        match item {
            Item::Error => return false,
            Item::Literal(_) | Item::OwnedLiteral(_) | Item::Space(_) | Item::OwnedSpace(_) => {}
            Item::Numeric(Numeric::Timestamp, _) => has_unix_ts = true,
            Item::Fixed(
                Fixed::TimezoneOffset
                | Fixed::TimezoneOffsetColon
                | Fixed::TimezoneOffsetDoubleColon
                | Fixed::TimezoneOffsetTripleColon
                | Fixed::TimezoneOffsetZ
                | Fixed::RFC2822
                | Fixed::RFC3339,
            ) => has_tz_offset = true,
            Item::Numeric(_, _) | Item::Fixed(_) => has_civil_or_time = true,
        }
    }
    (has_unix_ts && !has_civil_or_time && !has_tz_offset) || (!has_unix_ts && has_tz_offset)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pg_format_and_explicit_instant() {
        assert_eq!(
            pg_format_to_strftime("%Y-%m-%dT%H:%M:%S%.f%z"),
            "%Y-%m-%dT%H:%M:%S%.f%z"
        );
        assert_eq!(
            pg_format_to_strftime("YYYY-MON-DD\"T\"HH24:MI:SS.FFTZH:TZM MONDAY"),
            "%Y-%b-%d\"T\"%H:%M:%S.%f%z MONDAY"
        );
        for ok in ["%Y-%m-%dT%H:%M:%S%.f%z", "%Y-%m-%dT%H:%M:%S%:z", "%s"] {
            assert!(strftime_carries_explicit_instant(ok), "{ok}");
        }
        for bad in ["%Y-%m-%dT%H:%M:%S%.f-04:00", "%Y-%m-%d %H:%M:%S", "%s %Y"] {
            assert!(!strftime_carries_explicit_instant(bad), "{bad}");
        }
    }
}
