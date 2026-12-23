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

use std::borrow::Cow;
use std::fmt::Write as _;
use std::io::Write;

use chrono::format::Item;
use chrono::format::StrftimeItems;
use databend_common_expression::FunctionDomain;
use databend_common_expression::FunctionRegistry;
use databend_common_expression::display::error_value;
pub(super) use databend_common_expression::pg_format_to_strftime;
use databend_common_expression::try_vectorize_with_builder_2_arg;
use databend_common_expression::types::DateType;
use databend_common_expression::types::NullableType;
use databend_common_expression::types::StringType;
use databend_common_expression::types::TimestampType;
use databend_common_expression::types::date::date_to_string;
use databend_common_expression::types::nullable::NullableDomain;
use databend_common_expression::types::string::StringDomain;
use databend_common_expression::types::timestamp::timestamp_from_micros;
use databend_common_expression::types::timestamp::timestamp_to_string;
use databend_common_expression::types::timestamp_tz::TimestampTzType;
use databend_common_expression::vectorize_with_builder_1_arg;

// Keep locale-dependent formats and fractional precision stable across datetime backends.
fn replace_time_format(format: &str) -> Cow<'_, str> {
    let normalized = if ["%c", "x", "X"].iter().any(|f| format.contains(f)) {
        Cow::Owned(
            format
                .replace("%c", "%x %X")
                .replace("%x", "%F")
                .replace("%X", "%T"),
        )
    } else {
        Cow::Borrowed(format)
    };

    if !normalized.contains("%C") && !normalized.contains("%f") {
        return normalized;
    }

    let mut result = String::with_capacity(normalized.len() + 1);
    let mut chars = normalized.chars();
    while let Some(ch) = chars.next() {
        if ch != '%' {
            result.push(ch);
            continue;
        }
        match chars.next() {
            Some('%') => result.push_str("%%"),
            Some('C') => result.push_str("%-C"),
            // Chrono's bare %f uses nanoseconds; Databend formats microseconds.
            Some('f') => result.push_str("%6f"),
            Some(next) => {
                result.push('%');
                result.push(next);
            }
            None => result.push('%'),
        }
    }
    Cow::Owned(result)
}

pub(super) fn register(registry: &mut FunctionRegistry) {
    registry.register_aliases("to_string", &["date_format", "strftime", "to_char"]);
    registry.register_combine_nullable_2_arg::<TimestampType, StringType, StringType, _, _>(
        "to_string",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_2_arg::<TimestampType, StringType, NullableType<StringType>, _>(
            |micros, format, output, ctx| {
                let ts = timestamp_from_micros(micros, &ctx.func_ctx.tz);
                let format = prepare_format_string(format, &ctx.func_ctx.date_format_style);
                let items = StrftimeItems::new(&format).collect::<Vec<_>>();
                let mut rendered = String::new();
                if items.iter().any(|item| matches!(item, Item::Error))
                    || write!(rendered, "{}", ts.format_with_items(items.iter())).is_err()
                {
                    output.builder.commit_row();
                    output.validity.push(true);
                    return Err(format!("{} is invalid time format", error_value(&format)));
                }
                output.builder.put_and_commit(rendered);
                output.validity.push(true);
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_1_arg::<DateType, StringType, _>(
        "to_string",
        |_, _| FunctionDomain::Full,
        vectorize_with_builder_1_arg::<DateType, StringType>(|val, output, _| {
            write!(output.row_buffer, "{}", date_to_string(val)).unwrap();
            output.commit_row();
        }),
    );

    registry.register_passthrough_nullable_1_arg::<TimestampType, StringType, _>(
        "to_string",
        |_, _| FunctionDomain::Full,
        vectorize_with_builder_1_arg::<TimestampType, StringType>(|val, output, ctx| {
            write!(
                output.row_buffer,
                "{}",
                timestamp_to_string(val, &ctx.func_ctx.tz)
            )
            .unwrap();
            output.commit_row();
        }),
    );

    registry.register_passthrough_nullable_1_arg::<TimestampTzType, StringType, _>(
        "to_string",
        |_, _| FunctionDomain::Full,
        vectorize_with_builder_1_arg::<TimestampTzType, StringType>(|val, output, _ctx| {
            write!(output.row_buffer, "{}", val).unwrap();
            output.commit_row();
        }),
    );

    registry.register_combine_nullable_1_arg::<DateType, StringType, _, _>(
        "try_to_string",
        |_, _| {
            FunctionDomain::Domain(NullableDomain {
                has_null: false,
                value: Some(Box::new(StringDomain {
                    min: "".to_string(),
                    max: None,
                })),
            })
        },
        vectorize_with_builder_1_arg::<DateType, NullableType<StringType>>(|val, output, _| {
            write!(output.builder.row_buffer, "{}", date_to_string(val)).unwrap();
            output.builder.commit_row();
            output.validity.push(true);
        }),
    );

    registry.register_combine_nullable_1_arg::<TimestampType, StringType, _, _>(
        "try_to_string",
        |_, _| {
            FunctionDomain::Domain(NullableDomain {
                has_null: false,
                value: Some(Box::new(StringDomain {
                    min: "".to_string(),
                    max: None,
                })),
            })
        },
        vectorize_with_builder_1_arg::<TimestampType, NullableType<StringType>>(
            |val, output, ctx| {
                write!(
                    output.builder.row_buffer,
                    "{}",
                    timestamp_to_string(val, &ctx.func_ctx.tz)
                )
                .unwrap();
                output.builder.commit_row();
                output.validity.push(true);
            },
        ),
    );
}

fn prepare_format_string(format: &str, date_format_style: &str) -> String {
    let processed_format = if date_format_style == "oracle" {
        pg_format_to_strftime(format)
    } else {
        format.to_string()
    };
    replace_time_format(&processed_format).to_string()
}
