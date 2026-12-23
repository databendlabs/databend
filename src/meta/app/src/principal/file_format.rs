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

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::fmt::Display;
use std::fmt::Formatter;
use std::str::FromStr;

use databend_common_ast::ast::ColumnMatchMode;
use databend_common_ast::ast::CopyIntoTableOptions;
use databend_common_ast::ast::FileFormatOptions;
use databend_common_ast::ast::FileFormatValue;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_io::GeometryDataType;
use databend_common_io::constants::NULL_BYTES_ESCAPE;
use databend_common_io::escape_string;
use databend_common_io::prelude::BinaryDisplayFormat;
use encoding_rs::Encoding;
use paste::paste;
use serde::Deserialize;
use serde::Serialize;

use crate::principal::StageFileCompression;
use crate::principal::StageFileFormatType;

const OPT_FIELD_DELIMITER: &str = "field_delimiter";
const OPT_RECORDE_DELIMITER: &str = "record_delimiter";
const OPT_SKIP_HEADER: &str = "skip_header";
const OPT_OUTPUT_HEADER: &str = "output_header";
const OPT_NAN_DISPLAY: &str = "nan_display";
const OPT_NULL_DISPLAY: &str = "null_display";
const OPT_ESCAPE: &str = "escape";
const OPT_QUOTE: &str = "quote";
const OPT_QUOTE_STYLE: &str = "quote_style";
const OPT_ROW_TAG: &str = "row_tag";
const OPT_ERROR_ON_COLUMN_COUNT_MISMATCH: &str = "error_on_column_count_mismatch";
const OPT_ALLOW_QUOTED_NULLS: &str = "allow_quoted_nulls";
const OPT_TRIM_SPACE: &str = "trim_space";
const OPT_QUOTED_EMPTY_FIELD_AS: &str = "quoted_empty_field_as";
const MISSING_FIELD_AS: &str = "missing_field_as";
const NULL_FIELD_AS: &str = "null_field_as";
const NULL_IF: &str = "null_if";
const OPT_EMPTY_FIELD_AS: &str = "empty_field_as";
const OPT_BINARY_FORMAT: &str = "binary_format";
const OPT_USE_LOGIC_TYPE: &str = "use_logic_type";
const OPT_ENCODING: &str = "encoding";
const OPT_ENCODING_ERROR_MODE: &str = "encoding_error_mode";
const DEFAULT_FILE_FORMAT_ENCODING: &str = "UTF-8";
const DEFAULT_FILE_FORMAT_ENCODING_ERROR: &str = "strict";

/// File format parameters after checking and parsing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum FileFormatParams {
    Csv(CsvFileFormatParams),
    #[serde(alias = "Tsv")]
    Text(TextFileFormatParams),
    NdJson(NdJsonFileFormatParams),
    Json(JsonFileFormatParams),
    Xml(XmlFileFormatParams),
    Parquet(ParquetFileFormatParams),
    Orc(OrcFileFormatParams),
    Avro(AvroFileFormatParams),
    Lance(LanceFileFormatParams),
    Arrow(ArrowFileFormatParams),
    ArrowStream(ArrowFileFormatParams),
}

impl FileFormatParams {
    pub fn get_type(&self) -> StageFileFormatType {
        match self {
            FileFormatParams::Csv(_) => StageFileFormatType::Csv,
            FileFormatParams::Text(_) => StageFileFormatType::Text,
            FileFormatParams::NdJson(_) => StageFileFormatType::NdJson,
            FileFormatParams::Json(_) => StageFileFormatType::Json,
            FileFormatParams::Xml(_) => StageFileFormatType::Xml,
            FileFormatParams::Parquet(_) => StageFileFormatType::Parquet,
            FileFormatParams::Orc(_) => StageFileFormatType::Orc,
            FileFormatParams::Avro(_) => StageFileFormatType::Avro,
            FileFormatParams::Lance(_) => StageFileFormatType::Lance,
            FileFormatParams::Arrow(_) => StageFileFormatType::Arrow,
            FileFormatParams::ArrowStream(_) => StageFileFormatType::ArrowStream,
        }
    }

    pub fn suffix(&self) -> &str {
        match self {
            FileFormatParams::Csv(_) => ".csv",
            FileFormatParams::Text(_) => ".txt",
            FileFormatParams::NdJson(_) => ".ndjson",
            FileFormatParams::Json(_) => ".json",
            FileFormatParams::Xml(_) => ".xml",
            FileFormatParams::Parquet(_) => ".parquet",
            FileFormatParams::Orc(_) => ".orc",
            FileFormatParams::Avro(_) => ".avro",
            FileFormatParams::Lance(_) => ".lance",
            FileFormatParams::Arrow(_) => ".arrow",
            FileFormatParams::ArrowStream(_) => ".arrow_stream",
        }
    }

    pub fn support_streaming_load(&self) -> bool {
        matches!(
            self,
            FileFormatParams::Csv(_)
                | FileFormatParams::Text(_)
                | FileFormatParams::NdJson(_)
                | FileFormatParams::Parquet(_)
                | FileFormatParams::Arrow(_)
                | FileFormatParams::ArrowStream(_)
        )
    }

    pub fn default_by_type(format_type: StageFileFormatType) -> Result<Self> {
        match format_type {
            StageFileFormatType::Parquet => {
                Ok(FileFormatParams::Parquet(ParquetFileFormatParams::default()))
            }
            StageFileFormatType::Csv => Ok(FileFormatParams::Csv(CsvFileFormatParams::default())),
            StageFileFormatType::Text => {
                Ok(FileFormatParams::Text(TextFileFormatParams::default()))
            }
            StageFileFormatType::NdJson => {
                Ok(FileFormatParams::NdJson(NdJsonFileFormatParams::default()))
            }
            StageFileFormatType::Json => {
                Ok(FileFormatParams::Json(JsonFileFormatParams::default()))
            }
            StageFileFormatType::Orc => Ok(FileFormatParams::Orc(OrcFileFormatParams::default())),
            StageFileFormatType::Avro => {
                Ok(FileFormatParams::Avro(AvroFileFormatParams::default()))
            }
            StageFileFormatType::Lance => {
                Ok(FileFormatParams::Lance(LanceFileFormatParams::default()))
            }
            StageFileFormatType::Arrow => {
                Ok(FileFormatParams::Arrow(ArrowFileFormatParams::default()))
            }
            StageFileFormatType::ArrowStream => Ok(FileFormatParams::ArrowStream(
                ArrowFileFormatParams::default(),
            )),
            _ => Err(ErrorCode::IllegalFileFormat(format!(
                "Unsupported file format type: {:?}",
                format_type
            ))),
        }
    }

    pub fn compression(&self) -> StageFileCompression {
        match self {
            FileFormatParams::Csv(v) => v.compression,
            FileFormatParams::Text(v) => v.compression,
            FileFormatParams::NdJson(v) => v.compression,
            FileFormatParams::Json(v) => v.compression,
            FileFormatParams::Xml(v) => v.compression,
            FileFormatParams::Parquet(v) => v.compression,
            FileFormatParams::Orc(_) => StageFileCompression::None,
            FileFormatParams::Avro(_) => StageFileCompression::None,
            FileFormatParams::Lance(_) => StageFileCompression::None,
            FileFormatParams::Arrow(_) | FileFormatParams::ArrowStream(_) => {
                StageFileCompression::None
            }
        }
    }

    pub fn check_copy_options(&self, options: &mut CopyIntoTableOptions) -> Result<()> {
        if let Some(m) = &options.column_match_mode {
            match self {
                FileFormatParams::Parquet(_) => {
                    if let ColumnMatchMode::Position = m {
                        return Err(ErrorCode::BadArguments(
                            "COLUMN_MATCH_MODE=POSITION not supported yet.",
                        ));
                    }
                }
                _ => {
                    return Err(ErrorCode::BadArguments(
                        "COLUMN_MATCH_MODE can only apply to Parquet for now.",
                    ));
                }
            }
        }
        if options.sorted_by_cluster_key
            && !matches!(
                self,
                FileFormatParams::Csv(_)
                    | FileFormatParams::NdJson(_)
                    | FileFormatParams::Text(_)
                    | FileFormatParams::Parquet(_)
            )
        {
            return Err(ErrorCode::BadArguments(
                "SORTED_BY_CLUSTER_KEY only supports CSV, NDJSON, TEXT and PARQUET files for now.",
            ));
        }
        Ok(())
    }

    pub fn need_field_default(&self) -> bool {
        match self {
            FileFormatParams::Parquet(v) => v.missing_field_as == NullAs::FieldDefault,
            FileFormatParams::Csv(v) => {
                v.empty_field_as == EmptyFieldAs::FieldDefault
                    || v.quoted_empty_field_as == EmptyFieldAs::FieldDefault
            }
            FileFormatParams::NdJson(v) => {
                v.null_field_as == NullAs::FieldDefault
                    || v.missing_field_as == NullAs::FieldDefault
            }
            FileFormatParams::Arrow(v) | FileFormatParams::ArrowStream(v) => {
                v.missing_field_as == NullAs::FieldDefault
            }
            _ => true,
        }
    }

    pub fn try_from_reader(mut reader: FileFormatOptionsReader, old: bool) -> Result<Self> {
        let typ = reader.take_type()?;
        let params = match typ {
            StageFileFormatType::Xml => {
                let default = XmlFileFormatParams::default();
                let row_tag = reader.take_string(OPT_ROW_TAG, default.row_tag);
                let compression = reader.take_compression_default_none()?;
                FileFormatParams::Xml(XmlFileFormatParams {
                    compression,
                    row_tag,
                })
            }
            StageFileFormatType::Json => {
                let compression = reader.take_compression_default_none()?;
                FileFormatParams::Json(JsonFileFormatParams { compression })
            }
            StageFileFormatType::NdJson => {
                let compression = reader.take_compression_default_none()?;
                let missing_field_as = reader.options.remove(MISSING_FIELD_AS);
                let null_field_as = reader.options.remove(NULL_FIELD_AS);
                let null_if = parse_null_if(reader.options.remove(NULL_IF))?;
                FileFormatParams::NdJson(NdJsonFileFormatParams::try_create(
                    compression,
                    missing_field_as.as_deref(),
                    null_field_as.as_deref(),
                    null_if,
                )?)
            }
            StageFileFormatType::Avro => {
                let compression = reader.take_compression_default_none()?;
                let missing_field_as = reader.options.remove(MISSING_FIELD_AS);
                let use_logic_type = reader.take_bool(OPT_USE_LOGIC_TYPE, true)?;
                let null_if = parse_null_if(reader.options.remove(NULL_IF))?;
                FileFormatParams::Avro(AvroFileFormatParams::try_create(
                    compression,
                    missing_field_as.as_deref(),
                    null_if,
                    Some(use_logic_type),
                )?)
            }
            StageFileFormatType::Parquet => {
                let compression = reader.take_compression(StageFileCompression::Zstd)?;
                let missing_field_as = reader.options.remove(MISSING_FIELD_AS);
                let use_logic_type = reader.take_bool(OPT_USE_LOGIC_TYPE, true)?;
                let null_if = parse_null_if(reader.options.remove(NULL_IF))?;
                FileFormatParams::Parquet(ParquetFileFormatParams::try_create(
                    compression,
                    missing_field_as.as_deref(),
                    null_if,
                    Some(use_logic_type),
                )?)
            }
            StageFileFormatType::Orc => {
                let missing_field_as = reader.options.remove(MISSING_FIELD_AS);
                FileFormatParams::Orc(OrcFileFormatParams::try_create(
                    missing_field_as.as_deref(),
                )?)
            }
            StageFileFormatType::Lance => FileFormatParams::Lance(LanceFileFormatParams::default()),
            StageFileFormatType::Arrow => {
                let missing_field_as = reader.options.remove(MISSING_FIELD_AS);
                FileFormatParams::Arrow(ArrowFileFormatParams::try_create(
                    missing_field_as.as_deref(),
                )?)
            }
            StageFileFormatType::ArrowStream => {
                let missing_field_as = reader.options.remove(MISSING_FIELD_AS);
                FileFormatParams::ArrowStream(ArrowFileFormatParams::try_create(
                    missing_field_as.as_deref(),
                )?)
            }
            StageFileFormatType::Csv => {
                let default = CsvFileFormatParams::default();
                let compression = reader.take_compression_default_none()?;
                let headers = reader.take_u64(OPT_SKIP_HEADER, default.headers)?;
                let field_delimiter =
                    reader.take_string(OPT_FIELD_DELIMITER, default.field_delimiter);
                let record_delimiter =
                    reader.take_string(OPT_RECORDE_DELIMITER, default.record_delimiter);
                let nan_display = reader.take_string(OPT_NAN_DISPLAY, default.nan_display);
                let escape = reader.take_string(OPT_ESCAPE, default.escape);
                let quote = reader.take_string(OPT_QUOTE, default.quote);
                let quote_style = reader.take_csv_quote_style(default.quote_style)?;
                // Snowflake `NULL_IF = ('<str>')`: CSV has a single NULL spelling.
                let null_if = parse_null_if(reader.options.remove(NULL_IF))?;
                let null_display = match null_if.as_slice() {
                    [] => reader.take_string(OPT_NULL_DISPLAY, default.null_display),
                    [value] if !reader.options.contains_key(OPT_NULL_DISPLAY) => value.clone(),
                    _ => {
                        return Err(ErrorCode::InvalidArgument(
                            "NULL_IF of CSV takes a single string and cannot be used with NULL_DISPLAY",
                        ));
                    }
                };
                let encoding = reader.take_string(OPT_ENCODING, default.encoding);
                let encoding_error_mode =
                    reader.take_string(OPT_ENCODING_ERROR_MODE, default.encoding_error_mode);
                let empty_field_as = reader
                    .options
                    .remove(OPT_EMPTY_FIELD_AS)
                    .map(|s| EmptyFieldAs::from_str(&s))
                    .transpose()?
                    .unwrap_or_default();
                let binary_format = reader
                    .options
                    .remove(OPT_BINARY_FORMAT)
                    .map(|s| BinaryFormat::from_str(&s))
                    .transpose()?
                    .unwrap_or_default();
                let error_on_column_count_mismatch = reader.take_bool(
                    OPT_ERROR_ON_COLUMN_COUNT_MISMATCH,
                    default.error_on_column_count_mismatch,
                )?;
                let allow_quoted_nulls =
                    reader.take_bool(OPT_ALLOW_QUOTED_NULLS, default.allow_quoted_nulls)?;
                let trim_space = reader.take_bool(OPT_TRIM_SPACE, default.trim_space)?;
                let quoted_empty_field_as = reader
                    .options
                    .remove(OPT_QUOTED_EMPTY_FIELD_AS)
                    .map(|s| EmptyFieldAs::from_str(&s))
                    .transpose()?
                    .unwrap_or(default.quoted_empty_field_as.clone());
                let output_header = reader.take_bool(OPT_OUTPUT_HEADER, default.output_header)?;
                FileFormatParams::Csv(CsvFileFormatParams {
                    compression,
                    headers,
                    field_delimiter,
                    record_delimiter,
                    null_display,
                    nan_display,
                    escape,
                    quote,
                    quote_style,
                    error_on_column_count_mismatch,
                    allow_quoted_nulls,
                    trim_space,
                    encoding,
                    encoding_error_mode,
                    quoted_empty_field_as,
                    empty_field_as,
                    binary_format,
                    output_header,
                    geometry_format: std::default::Default::default(),
                })
            }
            StageFileFormatType::Text => {
                let default = TextFileFormatParams::default();
                let compression = reader.take_compression_default_none()?;
                let headers = reader.take_u64(OPT_SKIP_HEADER, default.headers)?;
                let field_delimiter =
                    reader.take_string(OPT_FIELD_DELIMITER, default.field_delimiter);
                let record_delimiter =
                    reader.take_string(OPT_RECORDE_DELIMITER, default.record_delimiter);
                let nan_display = reader.take_string(OPT_NAN_DISPLAY, default.nan_display);
                let escape = reader.take_string(OPT_ESCAPE, default.escape);
                let quote = reader.take_string(OPT_QUOTE, default.quote);
                let null_display = reader.take_string(OPT_NULL_DISPLAY, default.null_display);
                let encoding = reader.take_string(OPT_ENCODING, default.encoding);
                let encoding_error_mode =
                    reader.take_string(OPT_ENCODING_ERROR_MODE, default.encoding_error_mode);
                let empty_field_as = reader
                    .options
                    .remove(OPT_EMPTY_FIELD_AS)
                    .map(|s| EmptyFieldAs::from_str(&s))
                    .transpose()?
                    .unwrap_or(EmptyFieldAs::FieldDefault);
                let error_on_column_count_mismatch = reader.take_bool(
                    OPT_ERROR_ON_COLUMN_COUNT_MISMATCH,
                    default.error_on_column_count_mismatch,
                )?;
                let trim_space = reader.take_bool(OPT_TRIM_SPACE, default.trim_space)?;
                let output_header = reader.take_bool(OPT_OUTPUT_HEADER, default.output_header)?;
                FileFormatParams::Text(TextFileFormatParams {
                    compression,
                    headers,
                    field_delimiter,
                    record_delimiter,
                    nan_display,
                    quote,
                    escape,
                    null_display,
                    encoding,
                    encoding_error_mode,
                    error_on_column_count_mismatch,
                    trim_space,
                    empty_field_as,
                    output_header,
                })
            }
        };
        if old {
            Ok(params)
        } else {
            params.check().map_err(|msg| {
                ErrorCode::BadArguments(format!(
                    "Invalid {} option value: {msg}",
                    params.get_type()
                ))
            })?;
            if reader.options.is_empty() {
                Ok(params)
            } else {
                Err(ErrorCode::IllegalFileFormat(format!(
                    "Unsupported options for {:?}:  {:?}",
                    typ, reader.options
                )))
            }
        }
    }

    pub fn check(&self) -> std::result::Result<(), String> {
        macro_rules! check_option {
            ($params:expr, $option_name:ident) => {{
                let v = &$params.$option_name;
                paste! { let check_fn  = [<check_$option_name>]; }
                check_fn(v).map_err(|msg| {
                    format!(
                        "{} is currently set to '{v}'. {msg}",
                        stringify!($option_name).to_ascii_uppercase(),
                    )
                })
            }};
        }

        match self {
            FileFormatParams::Text(p) => {
                check_field_delimiter_tsv(&p.field_delimiter).map_err(|msg| {
                    format!(
                        "{} is currently set to '{}'. {msg}",
                        OPT_FIELD_DELIMITER.to_ascii_uppercase(),
                        p.field_delimiter
                    )
                })?;
                check_option!(p, record_delimiter)?;
                check_option!(p, quote)?;
                check_option!(p, escape)?;
                check_option!(p, nan_display)?;
                check_option!(p, encoding)?;
                check_option!(p, encoding_error_mode)?;
            }
            FileFormatParams::Csv(p) => {
                check_field_delimiter_csv(&p.field_delimiter).map_err(|msg| {
                    format!(
                        "{} is currently set to '{}'. {msg}",
                        OPT_FIELD_DELIMITER.to_ascii_uppercase(),
                        p.field_delimiter
                    )
                })?;
                check_option!(p, record_delimiter)?;
                check_option!(p, quote)?;
                check_option!(p, escape)?;
                check_option!(p, nan_display)?;
                check_option!(p, encoding)?;
                check_option!(p, encoding_error_mode)?;
            }
            _ => {}
        }
        Ok(())
    }
}

impl Default for FileFormatParams {
    fn default() -> Self {
        FileFormatParams::Parquet(ParquetFileFormatParams {
            compression: StageFileCompression::Zstd,
            missing_field_as: NullAs::Error,
            null_if: vec![],
            use_logic_type: true,
        })
    }
}

pub struct FileFormatOptionsReader {
    pub options: BTreeMap<String, String>,
}

impl FileFormatOptionsReader {
    pub fn from_ast(options: &FileFormatOptions) -> Self {
        let options = options
            .options
            .iter()
            .map(|(k, v)| {
                let v = match v {
                    FileFormatValue::Keyword(v) => v.clone(),
                    FileFormatValue::Bool(v) => v.to_string(),
                    FileFormatValue::U64(v) => v.to_string(),
                    FileFormatValue::String(v) => v.clone(),
                    FileFormatValue::StringList(v) => serde_json::to_string(&v).unwrap(),
                };

                (k.clone(), v)
            })
            .collect();

        FileFormatOptionsReader { options }
    }

    pub fn from_map(options: BTreeMap<String, String>) -> Self {
        FileFormatOptionsReader { options }
    }

    fn take_string(&mut self, key: &str, default: String) -> String {
        self.options.remove(key).unwrap_or(default)
    }

    fn take_type(&mut self) -> Result<StageFileFormatType> {
        match (self.options.remove("type"), self.options.remove("format")) {
            (Some(t), None) | (None, Some(t)) => {
                StageFileFormatType::from_str(&t).map_err(ErrorCode::IllegalFileFormat)
            }
            (Some(_), Some(_)) => Err(ErrorCode::IllegalFileFormat(
                "Invalid FILE_FORMAT options: both TYPE and FORMAT option are present. \
                Please only use the TYPE to specify the file format type. The FORMAT option is deprecated.",
            )),
            (None, None) => Err(ErrorCode::IllegalFileFormat(
                "Invalid FILE_FORMAT options: FILE_FORMAT must include at least one of the TYPE or NAME option. \
                Currently, neither is specified.",
            )),
        }
    }

    fn take_compression_default_none(&mut self) -> Result<StageFileCompression> {
        self.take_compression(StageFileCompression::None)
    }
    fn take_compression(&mut self, default: StageFileCompression) -> Result<StageFileCompression> {
        match self.options.remove("compression") {
            Some(c) => StageFileCompression::from_str(&c).map_err(ErrorCode::IllegalFileFormat),
            None => Ok(default),
        }
    }

    fn take_u64(&mut self, key: &str, default: u64) -> Result<u64> {
        match self.options.remove(key) {
            Some(v) => Ok(u64::from_str(&v)?),
            None => Ok(default),
        }
    }

    fn take_bool(&mut self, key: &str, default: bool) -> Result<bool> {
        match self.options.remove(key) {
            Some(v) => Ok(bool::from_str(&v.to_lowercase()).map_err(|_| {
                ErrorCode::IllegalFileFormat(format!(
                    "Invalid boolean value {} for option {}.",
                    v, key
                ))
            })?),
            None => Ok(default),
        }
    }

    fn take_csv_quote_style(&mut self, default: CsvQuoteStyle) -> Result<CsvQuoteStyle> {
        match self.options.remove(OPT_QUOTE_STYLE) {
            Some(v) => CsvQuoteStyle::from_str(&v).map_err(ErrorCode::IllegalFileFormat),
            None => Ok(default),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CsvFileFormatParams {
    pub compression: StageFileCompression,

    // basic
    pub field_delimiter: String,
    pub record_delimiter: String,
    pub escape: String,
    pub quote: String,
    /// Controls whether CSV output quotes all non-NULL, non-numeric, or only necessary fields.
    #[serde(default)]
    pub quote_style: CsvQuoteStyle,
    pub error_on_column_count_mismatch: bool,
    #[serde(default)]
    pub trim_space: bool,

    // load only options
    pub allow_quoted_nulls: bool,
    pub empty_field_as: EmptyFieldAs,
    pub quoted_empty_field_as: EmptyFieldAs,

    // header
    pub headers: u64,
    pub output_header: bool,

    // field encoding/decoding
    pub nan_display: String,
    pub binary_format: BinaryFormat,
    pub geometry_format: GeometryDataType,
    pub null_display: String,
    #[serde(default = "default_file_format_encoding")]
    pub encoding: String,
    #[serde(default = "default_file_format_encoding_error")]
    pub encoding_error_mode: String,
}

impl Default for CsvFileFormatParams {
    fn default() -> Self {
        CsvFileFormatParams {
            compression: StageFileCompression::None,
            headers: 0,
            field_delimiter: ",".to_string(),
            record_delimiter: "\n".to_string(),
            escape: "".to_string(),
            quote: "\"".to_string(),
            quote_style: CsvQuoteStyle::default(),
            error_on_column_count_mismatch: true,
            trim_space: false,
            allow_quoted_nulls: false,
            empty_field_as: EmptyFieldAs::Null,
            quoted_empty_field_as: EmptyFieldAs::String,
            output_header: false,
            binary_format: Default::default(),
            geometry_format: GeometryDataType::default(),
            nan_display: "NaN".to_string(),
            null_display: NULL_BYTES_ESCAPE.to_string(),
            encoding: default_file_format_encoding(),
            encoding_error_mode: default_file_format_encoding_error(),
        }
    }
}

impl CsvFileFormatParams {
    pub fn downcast_unchecked(params: &FileFormatParams) -> &CsvFileFormatParams {
        match params {
            FileFormatParams::Csv(p) => p,
            _ => unreachable!(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TextFileFormatParams {
    pub compression: StageFileCompression,

    // basic
    pub headers: u64,
    pub field_delimiter: String,
    pub record_delimiter: String,
    pub escape: String,
    // not used
    pub quote: String,
    pub error_on_column_count_mismatch: bool,
    pub trim_space: bool,

    // load only options
    pub empty_field_as: EmptyFieldAs,

    // header
    pub output_header: bool,

    // field encoding/decoding
    pub nan_display: String,
    pub null_display: String,
    #[serde(default = "default_file_format_encoding")]
    pub encoding: String,
    #[serde(default = "default_file_format_encoding_error")]
    pub encoding_error_mode: String,
}

impl Default for TextFileFormatParams {
    fn default() -> Self {
        TextFileFormatParams {
            compression: StageFileCompression::None,
            headers: 0,
            field_delimiter: "\t".to_string(),
            record_delimiter: "\n".to_string(),
            escape: "\\".to_string(),
            // not used, only for compat
            quote: "\"".to_string(),
            error_on_column_count_mismatch: true,
            trim_space: false,
            empty_field_as: EmptyFieldAs::FieldDefault,
            output_header: false,
            nan_display: "NaN".to_string(),
            null_display: NULL_BYTES_ESCAPE.to_string(),
            encoding: default_file_format_encoding(),
            encoding_error_mode: default_file_format_encoding_error(),
        }
    }
}

impl TextFileFormatParams {
    pub fn downcast_unchecked(params: &FileFormatParams) -> &TextFileFormatParams {
        match params {
            FileFormatParams::Text(p) => p,
            _ => unreachable!(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct XmlFileFormatParams {
    pub compression: StageFileCompression,
    pub row_tag: String,
}

impl XmlFileFormatParams {
    pub fn downcast_unchecked(params: &FileFormatParams) -> &XmlFileFormatParams {
        match params {
            FileFormatParams::Xml(p) => p,
            _ => unreachable!(),
        }
    }
}

impl Default for XmlFileFormatParams {
    fn default() -> Self {
        XmlFileFormatParams {
            compression: StageFileCompression::None,
            row_tag: "row".to_string(),
        }
    }
}

/// used for both `missing_field_as` and `null_field_as`
/// for extensibility, it is stored as PB string in meta
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum NullAs {
    /// for `missing_field_as` only, and is default for it for safety,
    /// in case of wrong field names when creating table.
    #[default]
    Error,
    /// only valid for nullable column
    Null,
    /// defined when creating table, fallback to type default if no schema there
    FieldDefault,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum EmptyFieldAs {
    #[default]
    Null,
    String,
    FieldDefault,
}

/// Controls how CSV values are quoted during output.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum CsvQuoteStyle {
    /// Quote every non-NULL field in the CSV output.
    #[default]
    QuoteNotNull,
    /// Quote a field only when required by CSV syntax or to distinguish it from NULL.
    QuoteMinimal,
    /// Quote every non-NULL field except numbers and decimals.
    QuoteNonNumeric,
}

impl CsvQuoteStyle {
    pub fn is_quote_minimal(self) -> bool {
        matches!(self, Self::QuoteMinimal)
    }
}

impl FromStr for CsvQuoteStyle {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "quote_not_null" => Ok(Self::QuoteNotNull),
            "quote_non_numeric" => Ok(Self::QuoteNonNumeric),
            "quote_minimal" => Ok(Self::QuoteMinimal),
            _ => Err(format!(
                "Invalid option value: QUOTE_STYLE is set to {s}. The valid values are QUOTE_NOT_NULL | QUOTE_NON_NUMERIC | QUOTE_MINIMAL."
            )),
        }
    }
}

impl Display for CsvQuoteStyle {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        match self {
            Self::QuoteNotNull => write!(f, "quote_not_null"),
            Self::QuoteNonNumeric => write!(f, "quote_non_numeric"),
            Self::QuoteMinimal => write!(f, "quote_minimal"),
        }
    }
}

impl FromStr for EmptyFieldAs {
    type Err = ErrorCode;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "string" => Ok(Self::String),
            "null" => Ok(Self::Null),
            "field_default" => Ok(Self::FieldDefault),
            _ => Err(ErrorCode::InvalidArgument(format!(
                "Invalid option value. EMPTY_FIELD_AS is currently set to {s}. The valid values are NULL | STRING | FIELD_DEFAULT."
            ))),
        }
    }
}

impl Display for EmptyFieldAs {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        match self {
            Self::FieldDefault => write!(f, "FIELD_DEFAULT"),
            Self::Null => write!(f, "NULL"),
            Self::String => write!(f, "STRING"),
        }
    }
}

impl NullAs {
    fn parse(s: Option<&str>, option_name: &str, default: Self) -> Result<Self> {
        match s {
            Some(v) => v.parse::<NullAs>().map_err(|_| {
                let msg = format!("Invalid option value: {option_name} is set to {v}. The valid values are ERROR | NULL | FIELD_DEFAULT.");
                ErrorCode::InvalidArgument(msg)
            }),
            None => Ok(default),
        }
    }
}

impl FromStr for NullAs {
    type Err = ();

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "error" => Ok(NullAs::Error),
            "null" => Ok(NullAs::Null),
            "field_default" => Ok(NullAs::FieldDefault),
            _ => Err(()),
        }
    }
}

impl Display for NullAs {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        match self {
            NullAs::Error => write!(f, "ERROR"),
            NullAs::Null => write!(f, "NULL"),
            NullAs::FieldDefault => write!(f, "FIELD_DEFAULT"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum BinaryFormat {
    #[default]
    Hex,
    Base64,
}

impl BinaryFormat {
    pub fn to_display_format(&self) -> BinaryDisplayFormat {
        match self {
            BinaryFormat::Hex => BinaryDisplayFormat::Hex,
            BinaryFormat::Base64 => BinaryDisplayFormat::Base64,
        }
    }
}

impl FromStr for BinaryFormat {
    type Err = ErrorCode;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "hex" => Ok(Self::Hex),
            "base64" => Ok(Self::Base64),
            _ => Err(ErrorCode::InvalidArgument(format!(
                "Invalid option value: BINARY_FORMAT is set to {s}. The valid values are HEX | BASE64."
            ))),
        }
    }
}

impl Display for BinaryFormat {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        match self {
            Self::Hex => write!(f, "hex"),
            Self::Base64 => write!(f, "base64"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JsonFileFormatParams {
    pub compression: StageFileCompression,
}

impl JsonFileFormatParams {
    pub fn downcast_unchecked(params: &FileFormatParams) -> &JsonFileFormatParams {
        match params {
            FileFormatParams::Json(p) => p,
            _ => unreachable!(),
        }
    }
}

impl Default for JsonFileFormatParams {
    fn default() -> Self {
        JsonFileFormatParams {
            compression: StageFileCompression::None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NdJsonFileFormatParams {
    pub compression: StageFileCompression,
    pub missing_field_as: NullAs,
    pub null_field_as: NullAs,
    pub null_if: Vec<String>,
}

impl NdJsonFileFormatParams {
    pub fn try_create(
        compression: StageFileCompression,
        missing_field_as: Option<&str>,
        null_field_as: Option<&str>,
        null_if: Vec<String>,
    ) -> Result<Self> {
        let missing_field_as = NullAs::parse(missing_field_as, MISSING_FIELD_AS, NullAs::Error)?;
        let null_field_as = NullAs::parse(null_field_as, MISSING_FIELD_AS, NullAs::Null)?;
        if matches!(null_field_as, NullAs::Error) {
            return Err(ErrorCode::InvalidArgument(
                "Invalid option value: NULL_FIELD_AS is set to ERROR. The valid values are NULL | FIELD_DEFAULT.",
            ));
        }
        Ok(Self {
            compression,
            missing_field_as,
            null_field_as,
            null_if,
        })
    }
}

impl Default for NdJsonFileFormatParams {
    fn default() -> Self {
        NdJsonFileFormatParams {
            compression: StageFileCompression::None,
            missing_field_as: NullAs::Error,
            null_field_as: NullAs::FieldDefault,
            null_if: vec![],
        }
    }
}

impl NdJsonFileFormatParams {
    pub fn downcast_unchecked(params: &FileFormatParams) -> &NdJsonFileFormatParams {
        match params {
            FileFormatParams::NdJson(p) => p,
            _ => unreachable!(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AvroFileFormatParams {
    pub compression: StageFileCompression,
    pub missing_field_as: NullAs,
    pub null_if: Vec<String>,
    pub use_logic_type: bool,
}

impl AvroFileFormatParams {
    pub fn try_create(
        compression: StageFileCompression,
        missing_field_as: Option<&str>,
        null_if: Vec<String>,
        use_logic_type: Option<bool>,
    ) -> Result<Self> {
        let missing_field_as = NullAs::parse(missing_field_as, MISSING_FIELD_AS, NullAs::Error)?;
        if matches!(missing_field_as, NullAs::Null) {
            return Err(ErrorCode::InvalidArgument(
                "Invalid option value for Avro: NULL_FIELD_AS is set to NULL. The valid values are ERROR | FIELD_DEFAULT.",
            ));
        }
        Ok(Self {
            compression,
            missing_field_as,
            null_if,
            use_logic_type: use_logic_type.unwrap_or(true),
        })
    }
}

impl Default for crate::principal::AvroFileFormatParams {
    fn default() -> Self {
        crate::principal::AvroFileFormatParams {
            compression: StageFileCompression::None,
            missing_field_as: NullAs::Error,
            null_if: vec![],
            use_logic_type: true,
        }
    }
}

impl AvroFileFormatParams {
    pub fn downcast_unchecked(params: &FileFormatParams) -> &AvroFileFormatParams {
        match params {
            FileFormatParams::Avro(p) => p,
            _ => unreachable!(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParquetFileFormatParams {
    // used only for unload
    pub compression: StageFileCompression,
    pub missing_field_as: NullAs,
    pub null_if: Vec<String>,
    pub use_logic_type: bool,
}

impl Default for ParquetFileFormatParams {
    fn default() -> Self {
        Self {
            compression: StageFileCompression::Zstd,
            missing_field_as: Default::default(),
            null_if: Default::default(),
            use_logic_type: true,
        }
    }
}

impl ParquetFileFormatParams {
    pub fn try_create(
        compression: StageFileCompression,
        missing_field_as: Option<&str>,
        null_if: Vec<String>,
        use_logic_type: Option<bool>,
    ) -> Result<Self> {
        let missing_field_as = NullAs::parse(missing_field_as, MISSING_FIELD_AS, NullAs::Error)?;
        Ok(Self {
            compression,
            missing_field_as,
            null_if,
            use_logic_type: use_logic_type.unwrap_or(true),
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrcFileFormatParams {
    pub missing_field_as: NullAs,
}

impl OrcFileFormatParams {
    pub fn try_create(missing_field_as: Option<&str>) -> Result<Self> {
        let missing_field_as = NullAs::parse(missing_field_as, MISSING_FIELD_AS, NullAs::Error)?;
        Ok(Self { missing_field_as })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LanceFileFormatParams {}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArrowFileFormatParams {
    pub missing_field_as: NullAs,
}

impl ArrowFileFormatParams {
    pub fn try_create(missing_field_as: Option<&str>) -> Result<Self> {
        let missing_field_as = NullAs::parse(missing_field_as, MISSING_FIELD_AS, NullAs::Error)?;
        Ok(Self { missing_field_as })
    }
}

impl Display for FileFormatParams {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        match self {
            FileFormatParams::Csv(params) => {
                write!(
                    f,
                    "TYPE = CSV COMPRESSION = {:?} \
                     FIELD_DELIMITER = '{}' RECORD_DELIMITER = '{}' QUOTE = '{}' QUOTE_STYLE = {} ESCAPE = '{}' \
                     SKIP_HEADER= {} OUTPUT_HEADER= {} \
                     NULL_DISPLAY = '{}' NAN_DISPLAY = '{}' ENCODING = '{}' ENCODING_ERROR_MODE = '{}' EMPTY_FIELD_AS = {} BINARY_FORMAT = {} \
                     ERROR_ON_COLUMN_COUNT_MISMATCH = {} TRIM_SPACE = {} ALLOW_QUOTED_NULLS = {} QUOTED_EMPTY_FIELD_AS = {}",
                    params.compression,
                    escape_string(&params.field_delimiter),
                    escape_string(&params.record_delimiter),
                    escape_string(&params.quote),
                    params.quote_style,
                    escape_string(&params.escape),
                    params.headers,
                    params.output_header,
                    escape_string(&params.null_display),
                    escape_string(&params.nan_display),
                    escape_string(&params.encoding),
                    escape_string(&params.encoding_error_mode),
                    params.empty_field_as,
                    params.binary_format,
                    params.error_on_column_count_mismatch,
                    params.trim_space,
                    params.allow_quoted_nulls,
                    params.quoted_empty_field_as,
                )
            }
            FileFormatParams::Text(params) => {
                write!(
                    f,
                    "TYPE = TEXT COMPRESSION = {:?} \
                     FIELD_DELIMITER = '{}' RECORD_DELIMITER = '{}' ESCAPE = '{}' \
                     SKIP_HEADER = {} OUTPUT_HEADER = {} \
                     NULL_DISPLAY = '{}' NAN_DISPLAY = '{}' ENCODING = '{}' ENCODING_ERROR_MODE = '{}' EMPTY_FIELD_AS = {} \
                     ERROR_ON_COLUMN_COUNT_MISMATCH = {} TRIM_SPACE = {}",
                    params.compression,
                    escape_string(&params.field_delimiter),
                    escape_string(&params.record_delimiter),
                    escape_string(&params.escape),
                    params.headers,
                    params.output_header,
                    escape_string(&params.null_display),
                    escape_string(&params.nan_display),
                    escape_string(&params.encoding),
                    escape_string(&params.encoding_error_mode),
                    params.empty_field_as,
                    params.error_on_column_count_mismatch,
                    params.trim_space,
                )
            }
            FileFormatParams::Xml(params) => {
                write!(
                    f,
                    "TYPE = XML COMPRESSION = {:?} ROW_TAG = '{}'",
                    params.compression, params.row_tag
                )
            }
            FileFormatParams::Json(params) => {
                write!(f, "TYPE = JSON COMPRESSION = {:?}", params.compression)
            }
            FileFormatParams::NdJson(params) => {
                write!(
                    f,
                    "TYPE = NDJSON, COMPRESSION = {:?} MISSING_FIELD_AS = {} NULL_FIELDS_AS = {}",
                    params.compression, params.missing_field_as, params.null_field_as
                )
            }
            FileFormatParams::Avro(params) => {
                write!(f, "TYPE = AVRO, NULL_FIELDS_AS = {}", params.compression,)
            }
            FileFormatParams::Parquet(params) => {
                write!(
                    f,
                    "TYPE = PARQUET MISSING_FIELD_AS = {}",
                    params.missing_field_as
                )
            }
            FileFormatParams::Orc(params) => {
                write!(
                    f,
                    "TYPE = ORC MISSING_FIELD_AS = {}",
                    params.missing_field_as
                )
            }
            FileFormatParams::Lance(_) => {
                write!(f, "TYPE = LANCE")
            }
            FileFormatParams::Arrow(params) => {
                write!(
                    f,
                    "TYPE = ARROW MISSING_FIELD_AS = {}",
                    params.missing_field_as
                )
            }
            FileFormatParams::ArrowStream(params) => {
                write!(
                    f,
                    "TYPE = ARROW_STREAM MISSING_FIELD_AS = {}",
                    params.missing_field_as
                )
            }
        }
    }
}

pub fn check_row_tag(option: &str) -> std::result::Result<(), String> {
    let len = option.len();
    let (max, min) = (1024, 1);
    if len > max || len < min {
        Err("Expecting a non-empty string containing at most 1024 characters.".to_string())
    } else {
        Ok(())
    }
}

pub fn check_field_delimiter(option: &str) -> std::result::Result<(), String> {
    if option.len() == 1 && (!option.as_bytes()[0].is_ascii_alphanumeric()) {
        Ok(())
    } else {
        Err("Expecting a single one-byte, non-alphanumeric character.".into())
    }
}

pub fn check_field_delimiter_tsv(option: &str) -> std::result::Result<(), String> {
    if option.is_empty() {
        Ok(())
    } else {
        check_field_delimiter(option)
    }
}

pub fn check_field_delimiter_csv(option: &str) -> std::result::Result<(), String> {
    if option.len() == 1 && option.as_bytes()[0].is_ascii_alphanumeric() {
        Err("Expecting a non-alphanumeric character.".into())
    } else if option.len() > 20 {
        Err("Expecting at most 20 bytes.".into())
    } else if option.is_empty() {
        Err("Should not be empty.".into())
    } else {
        Ok(())
    }
}

/// `\r\n` or u8
pub fn check_record_delimiter(option: &str) -> std::result::Result<(), String> {
    if (option.len() == 1 && (!option.as_bytes()[0].is_ascii_alphanumeric())) || option == "\r\n" {
        Ok(())
    } else {
        Err("Expecting a single one-byte, non-alphanumeric character or '\\r\\n'.".into())
    }
}

fn check_nan_display(nan_display: &str) -> std::result::Result<(), String> {
    check_choices(nan_display, &["nan", "NaN", "null", "NULL"])
}

fn default_file_format_encoding() -> String {
    DEFAULT_FILE_FORMAT_ENCODING.to_string()
}

fn default_file_format_encoding_error() -> String {
    DEFAULT_FILE_FORMAT_ENCODING_ERROR.to_string()
}

pub fn check_encoding(option: &str) -> std::result::Result<(), String> {
    if option.is_empty() {
        return Err("Should not be empty.".into());
    }

    if Encoding::for_label_no_replacement(option.trim().as_bytes()).is_none() {
        return Err("Unsupported encoding label.".into());
    }

    Ok(())
}

pub fn check_encoding_error_mode(option: &str) -> std::result::Result<(), String> {
    match option.to_ascii_lowercase().as_str() {
        "strict" | "replace" => Ok(()),
        _ => Err("The valid values are 'strict', 'replace'.".into()),
    }
}

pub fn check_quote(option: &str) -> std::result::Result<(), String> {
    check_choices(option, &["\'", "\"", "`"])
}

pub fn check_escape(option: &str) -> std::result::Result<(), String> {
    check_choices(option, &["\\", ""])
}

pub fn check_choices(v: &str, choices: &[&str]) -> std::result::Result<(), String> {
    if !choices.contains(&v) {
        let choices = choices
            .iter()
            .map(|s| format!("'{}'", escape_string(s)))
            .collect::<Vec<_>>();
        let choices = choices.join(", ");
        return Err(format!("The valid values are {choices}."));
    }
    Ok(())
}

fn parse_null_if(null_if: Option<String>) -> Result<Vec<String>> {
    match null_if {
        None => Ok(vec![]),
        Some(s) => {
            let values: Vec<String> = serde_json::from_str(&s).map_err(|_|
                ErrorCode::InvalidArgument(format!(
                    "Invalid option value: NULL_IF is currently set to {s} (in JSON). The valid values are a list of strings."
                )))?;
            Ok(values)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn get_text_params(options: BTreeMap<String, String>) -> TextFileFormatParams {
        let params =
            FileFormatParams::try_from_reader(FileFormatOptionsReader::from_map(options), false)
                .expect("tsv file format options should parse");
        match params {
            FileFormatParams::Text(v) => v,
            _ => unreachable!("expected tsv params"),
        }
    }

    fn get_csv_params(options: BTreeMap<String, String>) -> CsvFileFormatParams {
        let params =
            FileFormatParams::try_from_reader(FileFormatOptionsReader::from_map(options), false)
                .expect("csv file format options should parse");
        match params {
            FileFormatParams::Csv(v) => v,
            _ => unreachable!("expected csv params"),
        }
    }

    #[test]
    fn test_text_field_delimiter_empty_string() {
        let mut options = BTreeMap::new();
        options.insert("type".to_string(), "TEXT".to_string());
        options.insert("field_delimiter".to_string(), "".to_string());

        let params = get_text_params(options);
        assert_eq!(params.field_delimiter, "".to_string());
    }

    #[test]
    fn test_text_extended_options() {
        let mut options = BTreeMap::new();
        options.insert("type".to_string(), "TEXT".to_string());
        options.insert(
            "error_on_column_count_mismatch".to_string(),
            "false".to_string(),
        );
        options.insert("skip_header".to_string(), "2".to_string());
        options.insert("output_header".to_string(), "true".to_string());
        options.insert("null_display".to_string(), "NULL".to_string());
        options.insert("empty_field_as".to_string(), "string".to_string());
        options.insert("encoding".to_string(), "gbk".to_string());
        options.insert("encoding_error_mode".to_string(), "replace".to_string());
        options.insert("trim_space".to_string(), "true".to_string());

        let params = get_text_params(options);
        assert!(!params.error_on_column_count_mismatch);
        assert_eq!(params.headers, 2);
        assert!(params.output_header);
        assert_eq!(params.null_display, "NULL");
        assert_eq!(params.encoding, "gbk");
        assert_eq!(params.encoding_error_mode, "replace");
        assert_eq!(params.empty_field_as, EmptyFieldAs::String);
        assert!(params.trim_space);
    }

    #[test]
    fn test_csv_trim_space_option() {
        let mut options = BTreeMap::new();
        options.insert("type".to_string(), "CSV".to_string());
        options.insert("trim_space".to_string(), "true".to_string());

        let params = get_csv_params(options);
        assert!(params.trim_space);
    }

    #[test]
    fn test_csv_quote_style_option() {
        let mut options = BTreeMap::new();
        options.insert("type".to_string(), "CSV".to_string());
        options.insert("quote_style".to_string(), "quote_minimal".to_string());

        let params = get_csv_params(options);
        assert_eq!(params.quote_style, CsvQuoteStyle::QuoteMinimal);
    }

    #[test]
    fn test_text_encoding_error_default() {
        let mut options = BTreeMap::new();
        options.insert("type".to_string(), "TEXT".to_string());

        let params = get_text_params(options);
        assert_eq!(params.encoding_error_mode, "strict");
    }

    #[test]
    fn test_text_invalid_encoding_error() {
        let mut options = BTreeMap::new();
        options.insert("type".to_string(), "TEXT".to_string());
        options.insert("encoding_error_mode".to_string(), "ignore".to_string());

        let err =
            FileFormatParams::try_from_reader(FileFormatOptionsReader::from_map(options), false)
                .unwrap_err();
        assert!(err.message().contains("ENCODING_ERROR_MODE"));
    }

    #[test]
    fn test_text_invalid_encoding_label() {
        let mut options = BTreeMap::new();
        options.insert("type".to_string(), "TEXT".to_string());
        options.insert("encoding".to_string(), "utf8_typo".to_string());

        let err =
            FileFormatParams::try_from_reader(FileFormatOptionsReader::from_map(options), false)
                .unwrap_err();
        assert!(err.message().contains("ENCODING"));
    }

    #[test]
    fn test_csv_null_if_sets_null_display() {
        let csv_options = |null_if: &str, null_display: Option<&str>| {
            let mut options = BTreeMap::new();
            options.insert("type".to_string(), "CSV".to_string());
            options.insert("null_if".to_string(), null_if.to_string());
            if let Some(null_display) = null_display {
                options.insert("null_display".to_string(), null_display.to_string());
            }
            FileFormatOptionsReader::from_map(options)
        };

        let params = get_csv_params(csv_options(r#"["NULL"]"#, None).options);
        assert_eq!(params.null_display, "NULL");

        let params = get_csv_params(csv_options("[]", Some("nil")).options);
        assert_eq!(params.null_display, "nil");

        for reader in [
            csv_options(r#"["NULL", "null"]"#, None),
            csv_options(r#"["NULL"]"#, Some("nil")),
        ] {
            assert!(FileFormatParams::try_from_reader(reader, false).is_err());
        }
    }
}
