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

use std::io::Write as _;

use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::decimal::DecimalColumn;
use databend_common_expression::types::decimal::DecimalScalar;
use databend_common_expression::types::nullable::NullableColumn;
use databend_common_expression::types::opaque::OpaqueColumn;
use databend_common_io::display_decimal_128_trimmed;
use databend_common_io::display_decimal_256_trimmed;
use databend_common_io::prelude::OutputFormatSettings;
use databend_common_meta_app::principal::CsvFileFormatParams;
use databend_common_meta_app::principal::CsvQuoteStyle;
use databend_common_meta_app::principal::TextFileFormatParams;
use geozero::ToWkt;
use geozero::wkb::Ewkb;

use crate::field_encoder::FieldEncoderBytes;
use crate::field_encoder::FieldEncoderJSON;
use crate::field_encoder::helpers::write_tsv_escaped_string_with_record_delimiter;

/// CSV output always escapes quotes by doubling them. The input-only `ESCAPE`
/// option affects neither output quoting decisions nor the field contents.
#[derive(Clone)]
pub struct CsvQuoteSettings {
    pub quote_char: u8,
    pub quote_style: CsvQuoteStyle,
    pub field_delimiter: u8,
    pub record_delimiter: Vec<u8>,
    pub null_display: Vec<u8>,
}

impl CsvQuoteSettings {
    pub fn from_params(params: &CsvFileFormatParams) -> Self {
        Self {
            quote_char: params.quote.as_bytes()[0],
            quote_style: params.quote_style,
            field_delimiter: params.field_delimiter.as_bytes()[0],
            record_delimiter: params.record_delimiter.as_bytes().to_vec(),
            null_display: params.null_display.as_bytes().to_vec(),
        }
    }
}

pub enum StringFormatter {
    Csv(CsvQuoteSettings),
    Text {
        field_delimiter: u8,
        record_delimiter: u8,
    },
}

impl StringFormatter {
    fn write_binary(&self, bytes: &[u8], buf: &mut Vec<u8>) {
        match self {
            StringFormatter::Csv(settings) => write_csv_string_maybe_quoted(bytes, buf, settings),
            StringFormatter::Text { .. } => buf.extend_from_slice(bytes),
        }
    }

    fn write_string(&self, bytes: &[u8], buf: &mut Vec<u8>) {
        match self {
            StringFormatter::Csv(settings) => write_csv_string_maybe_quoted(bytes, buf, settings),
            StringFormatter::Text {
                field_delimiter,
                record_delimiter,
            } => write_tsv_escaped_string_with_record_delimiter(
                bytes,
                buf,
                *field_delimiter,
                *record_delimiter,
            ),
        }
    }
}

pub fn write_csv_string(bytes: &[u8], buf: &mut Vec<u8>, quote: u8) {
    buf.push(quote);
    let mut start = 0;

    for (i, &byte) in bytes.iter().enumerate() {
        if byte == quote {
            if start < i {
                buf.extend_from_slice(&bytes[start..i]);
            }
            buf.push(quote);
            buf.push(quote);
            start = i + 1;
        }
    }

    if start != bytes.len() {
        buf.extend_from_slice(&bytes[start..]);
    }
    buf.push(quote);
}

fn csv_string_needs_quotes(bytes: &[u8], settings: &CsvQuoteSettings) -> bool {
    // An unquoted empty field is read as NULL by default.
    bytes.is_empty()
        || bytes == settings.null_display
        || bytes.iter().any(|byte| {
            *byte == settings.quote_char
                || *byte == settings.field_delimiter
                || settings.record_delimiter[0] == *byte
        })
}

pub fn write_csv_string_maybe_quoted(bytes: &[u8], buf: &mut Vec<u8>, settings: &CsvQuoteSettings) {
    if settings.quote_style.is_quote_minimal() && !csv_string_needs_quotes(bytes, settings) {
        buf.extend_from_slice(bytes);
    } else {
        write_csv_string(bytes, buf, settings.quote_char);
    }
}

pub struct FieldEncoderCSV {
    pub simple: FieldEncoderBytes,
    pub nested: FieldEncoderJSON,
    pub string_formatter: StringFormatter,
}

impl FieldEncoderCSV {
    pub fn create_csv(params: &CsvFileFormatParams, mut settings: OutputFormatSettings) -> Self {
        settings.binary_format = params.binary_format.to_display_format();
        Self {
            simple: FieldEncoderBytes::create_for_csv(params, settings.clone()),
            nested: FieldEncoderJSON::create(settings),
            string_formatter: StringFormatter::Csv(CsvQuoteSettings::from_params(params)),
        }
    }

    pub fn create_tsv(params: &TextFileFormatParams, settings: OutputFormatSettings) -> Self {
        Self {
            simple: FieldEncoderBytes::create_for_tsv(params, settings.clone()),
            nested: FieldEncoderJSON::create(settings),
            string_formatter: StringFormatter::Text {
                field_delimiter: params.field_delimiter.as_bytes()[0],
                record_delimiter: *params.record_delimiter.as_bytes().last().unwrap(),
            },
        }
    }

    pub(crate) fn write_field(
        &self,
        column: &Column,
        row_index: usize,
        out_buf: &mut Vec<u8>,
    ) -> Result<()> {
        match &column {
            Column::Encoded(c) => c.with_row(row_index, |column, row| {
                self.write_field(column, row, out_buf)
            })?,
            Column::Nullable(deref!(c)) => self.write_nullable(c, row_index, out_buf)?,

            Column::Binary(c) => {
                let buf = unsafe { c.index_unchecked(row_index) };
                let encoded = self
                    .simple
                    .common_settings
                    .settings
                    .binary_format
                    .encode(buf)?;
                self.string_formatter.write_binary(&encoded, out_buf);
            }
            Column::Opaque(c) => self.write_opaque(c, row_index, out_buf)?,
            Column::String(c) => {
                let buf = unsafe { c.index_unchecked(row_index) };
                self.string_formatter.write_string(buf.as_bytes(), out_buf);
            }

            Column::Boolean(c) => {
                let bytes = if c.get_bit(row_index) {
                    &self.simple.common_settings.true_bytes
                } else {
                    &self.simple.common_settings.false_bytes
                };
                self.string_formatter.write_string(bytes, out_buf);
            }
            Column::EmptyArray { .. } => self.string_formatter.write_string(b"[]", out_buf),
            Column::EmptyMap { .. } => self.string_formatter.write_string(b"{}", out_buf),

            Column::Date(..)
            | Column::Timestamp(..)
            | Column::TimestampTz(..)
            | Column::TimestampNtz(..)
            | Column::Bitmap(..)
            | Column::Variant(..)
            | Column::Interval(_) => {
                let mut buf = Vec::new();
                self.simple
                    .write_field(column, row_index, &mut buf, false)?;
                self.string_formatter.write_string(&buf, out_buf);
            }

            Column::Geometry(g) => {
                let buf = unsafe { g.index_unchecked(row_index) };
                let geom = Ewkb(buf).to_ewkt(None).unwrap();
                self.string_formatter.write_string(geom.as_bytes(), out_buf);
            }

            Column::Geography(g) => {
                let geog = unsafe { g.index_unchecked(row_index) };
                let wkt = geog.to_ewkt().unwrap();
                self.string_formatter.write_string(wkt.as_bytes(), out_buf);
            }

            Column::Array(..) | Column::Map(..) | Column::Tuple(..) | Column::Vector(..) => {
                let mut buf = Vec::new();
                self.nested.write_field(column, row_index, &mut buf)?;
                self.string_formatter.write_string(&buf, out_buf);
            }

            Column::Number(_) | Column::Decimal(_) => {
                self.write_numeric(column, row_index, out_buf)?;
            }

            Column::Null { .. } => self.simple.write_null(out_buf),
        }
        Ok(())
    }

    fn write_numeric(
        &self,
        column: &Column,
        row_index: usize,
        out_buf: &mut Vec<u8>,
    ) -> Result<()> {
        let start = out_buf.len();
        if let Column::Decimal(c) = column {
            self.write_decimal_trimmed(c, row_index, out_buf);
        } else {
            self.simple.write_field(column, row_index, out_buf, false)?;
        }
        if let StringFormatter::Csv(settings) = &self.string_formatter {
            if settings.quote_style == CsvQuoteStyle::QuoteNotNull
                || csv_string_needs_quotes(&out_buf[start..], settings)
            {
                // Numeric renderings cannot contain any supported QUOTE character,
                // so surround the appended value without allocating a scratch buffer.
                out_buf.insert(start, settings.quote_char);
                out_buf.push(settings.quote_char);
            }
        }
        Ok(())
    }

    fn write_decimal_trimmed(
        &self,
        column: &DecimalColumn,
        row_index: usize,
        out_buf: &mut Vec<u8>,
    ) {
        match column.index(row_index).unwrap() {
            DecimalScalar::Decimal64(v, size) => {
                write!(
                    out_buf,
                    "{}",
                    display_decimal_128_trimmed(v as i128, size.scale())
                )
            }
            DecimalScalar::Decimal128(v, size) => {
                write!(out_buf, "{}", display_decimal_128_trimmed(v, size.scale()))
            }
            DecimalScalar::Decimal256(v, size) => {
                write!(
                    out_buf,
                    "{}",
                    display_decimal_256_trimmed(v.0, size.scale())
                )
            }
        }
        .unwrap();
    }

    fn write_nullable(
        &self,
        column: &NullableColumn<AnyType>,
        row_index: usize,
        out_buf: &mut Vec<u8>,
    ) -> Result<()> {
        if !column.validity().get_bit(row_index) {
            self.simple.write_null(out_buf);
            Ok(())
        } else {
            self.write_field(column.column(), row_index, out_buf)
        }
    }

    fn write_opaque(
        &self,
        column: &OpaqueColumn,
        row_index: usize,
        out_buf: &mut Vec<u8>,
    ) -> Result<()> {
        let scalar = unsafe { column.index_unchecked(row_index) };
        let bytes = scalar.to_le_bytes();
        let encoded = self
            .simple
            .common_settings
            .settings
            .binary_format
            .encode(&bytes)?;
        self.string_formatter.write_binary(&encoded, out_buf);
        Ok(())
    }
}
