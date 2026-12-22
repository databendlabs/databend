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
use std::fmt;
use std::fmt::Display;
use std::fmt::Formatter;
use std::str::FromStr;

use chrono::DateTime;
use chrono::Utc;
pub use databend_common_ast::ast::OnErrorMode;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_io::constants::NAN_BYTES_SNAKE;
use databend_common_io::escape_string;
use percent_encoding::AsciiSet;
use percent_encoding::NON_ALPHANUMERIC;
use percent_encoding::utf8_percent_encode;

use crate::principal::FileFormatParams;
use crate::principal::UserIdentity;
use crate::storage::StorageParams;
use crate::tenant::Tenant;

const STAGE_PATH_COMPONENT: &AsciiSet = &NON_ALPHANUMERIC.remove(b'_').remove(b'-');

// -- Internal stage
// CREATE [ OR REPLACE ] [ TEMPORARY ] STAGE [ IF NOT EXISTS ] <internal_stage_name>
// internalStageParams
// directoryTableParams
// [ FILE_FORMAT = ( { FORMAT_NAME = '<file_format_name>' | TYPE = { CSV | JSON | AVRO | ORC | PARQUET | XML } [ formatTypeOptions ] ) } ]
// [ COMMENT = '<string_literal>' ]
//
// -- External stage
// CREATE [ OR REPLACE ] [ TEMPORARY ] STAGE [ IF NOT EXISTS ] <external_stage_name>
// externalStageParams
// directoryTableParams
// [ FILE_FORMAT = ( { FORMAT_NAME = '<file_format_name>' | TYPE = { CSV | JSON | AVRO | ORC | PARQUET | XML } [ formatTypeOptions ] ) } ]
// [ COMMENT = '<string_literal>' ]
//
//
// WHERE
//
// externalStageParams (for Amazon S3) ::=
// 's3://<bucket>[/<path>/]'
// [ { CREDENTIALS = ( {  { AWS_KEY_ID = '<string>' AWS_SECRET_KEY = '<string>' [ AWS_TOKEN = '<string>' ] } | AWS_ROLE = '<string>'  } ) ) } ]
//
// ON_ERROR = { CONTINUE | SKIP_FILE | SKIP_FILE_<num> | SKIP_FILE_<num>% | ABORT_STATEMENT }
// SIZE_LIMIT = <num>

/// Maximum files per 'copy into table' commit.
pub const COPY_MAX_FILES_PER_COMMIT: usize = 15000;

/// Instruction for exceeding 'copy into table' file limit.
pub const COPY_MAX_FILES_COMMIT_MSG: &str = "Commit limit reached: 15,000 files for 'copy into table'. To handle more files, adjust 'CopyOption' with 'max_files=<num>'(e.g., 'max_files=10000') and perform several operations until all files are processed.";

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, Eq, PartialEq)]
pub enum StageType {
    /// LegacyInternal will be deprecated.
    ///
    /// Please never use this variant except in `proto_conv`. We keep this
    /// stage type for backward compatible.
    ///
    /// TODO(xuanwo): remove this when we are releasing v0.9.
    LegacyInternal,
    External,
    Internal,
    /// User Stage is the stage for every sql user.
    ///
    /// This is a stage that just in memory. We will not persist in metasrv
    User,
}

impl fmt::Display for StageType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let name = match self {
            // LegacyInternal will print the same name as Internal, this is by design.
            StageType::LegacyInternal => "Internal",
            StageType::External => "External",
            StageType::Internal => "Internal",
            StageType::User => "User",
        };
        write!(f, "{}", name)
    }
}

impl Default for StageType {
    fn default() -> Self {
        Self::External
    }
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Copy, Debug, Eq, PartialEq)]
pub enum StageFileCompression {
    Auto,
    Gzip,
    Bz2,
    Brotli,
    Zstd,
    Deflate,
    RawDeflate,
    Lzo,
    Snappy,
    Xz,
    Zip,
    None,
}

impl StageFileFormatType {
    pub fn has_inner_schema(&self) -> bool {
        matches!(self, StageFileFormatType::Parquet)
    }
}

impl Default for StageFileCompression {
    fn default() -> Self {
        Self::None
    }
}

impl FromStr for StageFileCompression {
    type Err = String;
    fn from_str(s: &str) -> std::result::Result<Self, String> {
        match s.to_lowercase().as_str() {
            "auto" => Ok(StageFileCompression::Auto),
            "gzip" => Ok(StageFileCompression::Gzip),
            "bz2" => Ok(StageFileCompression::Bz2),
            "brotli" => Ok(StageFileCompression::Brotli),
            "zstd" => Ok(StageFileCompression::Zstd),
            "deflate" => Ok(StageFileCompression::Deflate),
            "rawdeflate" | "raw_deflate" => Ok(StageFileCompression::RawDeflate),
            "lzo" => Ok(StageFileCompression::Lzo),
            "snappy" => Ok(StageFileCompression::Snappy),
            "xz" => Ok(StageFileCompression::Xz),
            "none" => Ok(StageFileCompression::None),
            "zip" => Ok(StageFileCompression::Zip),
            _ => Err("Unknown file compression type, must one of { auto | gzip | bz2 | brotli | zstd | deflate | raw_deflate | lzo | snappy | xz | zip | none }"
                .to_string()),
        }
    }
}

impl Display for StageFileCompression {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        match self {
            StageFileCompression::Auto => write!(f, "auto"),
            StageFileCompression::Gzip => write!(f, "gzip"),
            StageFileCompression::Bz2 => write!(f, "bz2"),
            StageFileCompression::Brotli => write!(f, "brotli"),
            StageFileCompression::Zstd => write!(f, "zstd"),
            StageFileCompression::Deflate => write!(f, "deflate"),
            StageFileCompression::RawDeflate => write!(f, "raw_deflate"),
            StageFileCompression::Lzo => write!(f, "lzo"),
            StageFileCompression::Snappy => write!(f, "snappy"),
            StageFileCompression::Xz => write!(f, "xz"),
            StageFileCompression::Zip => write!(f, "zip"),
            StageFileCompression::None => write!(f, "none"),
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, Eq, PartialEq)]
pub enum StageFileFormatType {
    Csv,
    Text,
    Json,
    NdJson,
    Avro,
    Orc,
    Parquet,
    Lance,
    Arrow,
    ArrowStream,
    Xml,
}

impl Default for StageFileFormatType {
    fn default() -> Self {
        Self::Parquet
    }
}

impl FromStr for StageFileFormatType {
    type Err = String;
    fn from_str(s: &str) -> std::result::Result<Self, String> {
        match s.to_uppercase().as_str() {
            "CSV" => Ok(StageFileFormatType::Csv),
            "TEXT" | "TSV" | "TABSEPARATED" => Ok(StageFileFormatType::Text),
            "NDJSON" | "JSONEACHROW" => Ok(StageFileFormatType::NdJson),
            "PARQUET" => Ok(StageFileFormatType::Parquet),
            "LANCE" => Ok(StageFileFormatType::Lance),
            "XML" => Ok(StageFileFormatType::Xml),
            "JSON" => Ok(StageFileFormatType::Json),
            "ORC" => Ok(StageFileFormatType::Orc),
            "AVRO" => Ok(StageFileFormatType::Avro),
            "ARROW" => Ok(StageFileFormatType::Arrow),
            "ARROW_STREAM" => Ok(StageFileFormatType::ArrowStream),
            _ => Err(format!(
                "Unknown file format type '{s}', must be one of ( CSV | TEXT | NDJSON | PARQUET | LANCE | ORC | AVRO | JSON | ARROW | ARROW_STREAM )"
            )),
        }
    }
}

impl Display for StageFileFormatType {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        match self {
            StageFileFormatType::Csv => write!(f, "CSV"),
            StageFileFormatType::Text => write!(f, "TEXT"),
            StageFileFormatType::Json => write!(f, "JSON"),
            StageFileFormatType::NdJson => write!(f, "NDJSON"),
            StageFileFormatType::Avro => write!(f, "AVRO"),
            StageFileFormatType::Orc => write!(f, "ORC"),
            StageFileFormatType::Parquet => write!(f, "PARQUET"),
            StageFileFormatType::Lance => write!(f, "LANCE"),
            StageFileFormatType::Arrow => write!(f, "ARROW"),
            StageFileFormatType::ArrowStream => write!(f, "ARROW_STREAM"),
            StageFileFormatType::Xml => write!(f, "XML"),
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, Eq, PartialEq)]
#[serde(default)]
pub struct FileFormatOptions {
    pub format: StageFileFormatType,
    // Number of lines at the start of the file to skip.
    pub skip_header: u64,
    pub field_delimiter: String,
    pub record_delimiter: String,
    pub nan_display: String,
    pub escape: String,
    pub compression: StageFileCompression,
    pub row_tag: String,
    pub quote: String,
    pub name: Option<String>,
}

impl Default for FileFormatOptions {
    fn default() -> Self {
        Self {
            format: StageFileFormatType::default(),
            record_delimiter: "\n".to_string(),
            field_delimiter: ",".to_string(),
            nan_display: NAN_BYTES_SNAKE.to_string(),
            skip_header: 0,
            escape: "".to_string(),
            compression: StageFileCompression::default(),
            row_tag: "row".to_string(),
            quote: "".to_string(),
            name: None,
        }
    }
}

impl FileFormatOptions {
    pub fn from_map(opts: &BTreeMap<String, String>) -> Result<Self> {
        let mut builder = FileFormatOptionsBuilder::default();
        builder.apply(opts)?;
        builder.build()
    }

    pub fn to_map(&self) -> BTreeMap<String, String> {
        let mut opts = BTreeMap::new();
        opts.insert("format".to_string(), self.format.to_string());
        opts.insert("skip_header".to_string(), self.skip_header.to_string());
        opts.insert(
            "field_delimiter".to_string(),
            self.field_delimiter.to_string(),
        );
        opts.insert(
            "record_delimiter".to_string(),
            self.record_delimiter.to_string(),
        );
        opts.insert("nan_display".to_string(), self.nan_display.to_string());
        opts.insert("escape".to_string(), self.escape.to_string());
        opts.insert("compression".to_string(), self.compression.to_string());
        opts.insert("row_tag".to_string(), self.row_tag.to_string());
        opts.insert("quote".to_string(), self.quote.to_string());
        if let Some(name) = &self.name {
            opts.insert("name".to_string(), name.to_string());
        }
        opts
    }

    pub fn default_by_type(format_type: StageFileFormatType) -> Self {
        let mut options = Self::default();
        match &format_type {
            StageFileFormatType::Csv => {
                options.quote = "\"".to_string();
            }
            StageFileFormatType::Text => {
                options.field_delimiter = "\t".to_string();
                options.escape = "\\".to_string();
            }
            _ => {}
        }
        options
    }
}

#[derive(Default)]
struct FileFormatOptionsBuilder {
    format: Option<StageFileFormatType>,
    skip_header: Option<u64>,
    field_delimiter: Option<String>,
    record_delimiter: Option<String>,
    nan_display: Option<String>,
    escape: Option<String>,
    compression: Option<StageFileCompression>,
    row_tag: Option<String>,
    quote: Option<String>,
    name: Option<String>,
}

impl FileFormatOptionsBuilder {
    fn build(self) -> Result<FileFormatOptions> {
        Ok(FileFormatOptions {
            format: self
                .format
                .ok_or_else(|| ErrorCode::SyntaxException("File format type must be specified"))?,
            skip_header: self.skip_header.unwrap_or_default(),
            field_delimiter: self.field_delimiter.unwrap_or_default(),
            record_delimiter: self.record_delimiter.unwrap_or_default(),
            nan_display: self.nan_display.unwrap_or_default(),
            escape: self.escape.unwrap_or_default(),
            compression: self.compression.unwrap_or_default(),
            row_tag: self.row_tag.unwrap_or_default(),
            quote: self.quote.unwrap_or_default(),
            name: self.name,
        })
    }

    fn apply(&mut self, opts: &BTreeMap<String, String>) -> Result<()> {
        if opts.is_empty() {
            return Ok(());
        }
        for (k, v) in opts.iter() {
            match k.as_str() {
                "format" | "type" => {
                    let format = StageFileFormatType::from_str(v)?;
                    self.format = Some(format);
                }
                "skip_header" => {
                    let skip_header = u64::from_str(v)?;
                    self.skip_header = Some(skip_header);
                }
                "field_delimiter" => self.field_delimiter = Some(v.clone()),
                "record_delimiter" => self.record_delimiter = Some(v.clone()),
                "nan_display" => self.nan_display = Some(v.clone()),
                "escape" => self.escape = Some(v.clone()),
                "compression" => {
                    let compression = StageFileCompression::from_str(v)?;
                    self.compression = Some(compression);
                }
                "row_tag" => self.row_tag = Some(v.clone()),
                "quote" => self.quote = Some(v.clone()),
                "name" => self.name = Some(v.clone()),
                _ => {
                    return Err(ErrorCode::BadArguments(format!(
                        "Unknown stage file format option {}",
                        k
                    )));
                }
            }
        }
        Ok(())
    }
}

impl Display for FileFormatOptions {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        write!(f, "TYPE = {}", self.format.to_string().to_uppercase())?;
        match self.format {
            StageFileFormatType::Csv => {
                write!(
                    f,
                    " FIELD_DELIMITER = '{}'",
                    escape_string(&self.field_delimiter)
                )?;
                write!(
                    f,
                    " RECORD_DELIMITER = '{}'",
                    escape_string(&self.record_delimiter)
                )?;
                write!(f, " QUOTE = '{}'", escape_string(&self.quote))?;
                write!(f, " ESCAPE = '{}'", escape_string(&self.escape))?;
                write!(f, " SKIP_HEADER = {}", self.skip_header)?;
                write!(f, " NAN_DISPLAY = '{}'", escape_string(&self.nan_display))?;
            }
            StageFileFormatType::Text => {
                write!(
                    f,
                    " FIELD_DELIMITER = '{}'",
                    escape_string(&self.field_delimiter)
                )?;
                write!(
                    f,
                    " RECORD_DELIMITER = '{}'",
                    escape_string(&self.record_delimiter)
                )?;
            }
            StageFileFormatType::Xml => {
                write!(f, " ROW_TAG = {}", escape_string(&self.row_tag))?;
            }
            _ => {}
        }
        Ok(())
    }
}

#[derive(serde::Serialize, serde::Deserialize, Default, Clone, Debug, Eq, PartialEq)]
#[serde(default)]
pub struct StageParams {
    pub storage: StorageParams,
}

// todo(yangxiufeng): not used, remove it later.
#[derive(serde::Serialize, serde::Deserialize, Clone, Default, Debug, Eq, PartialEq)]
#[serde(default)]
pub struct CopyOptions {
    pub on_error: OnErrorMode,
    pub size_limit: usize,
    pub max_files: usize,
    pub split_size: usize,
    pub purge: bool,
    pub disable_variant_check: bool,
    pub return_failed_only: bool,

    // unload only
    pub max_file_size: usize,
    pub single: bool,
    pub detailed_output: bool,
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, Eq, PartialEq)]
pub struct UserStageLocation {
    pub tenant: String,
    pub id: u64,
}

#[derive(serde::Serialize, serde::Deserialize, Default, Clone, Debug, Eq, PartialEq)]
#[serde(default)]
pub struct StageInfo {
    pub stage_name: String,
    pub stage_type: StageType,
    /// Storage identity of an isolated user stage, copied into its query plan.
    pub user_stage: Option<UserStageLocation>,
    pub stage_params: StageParams,
    /// Runtime flag to allow ambient credential chain usage for stage operators.
    ///
    /// This value is not persisted to meta and must be set explicitly when needed.
    #[serde(skip)]
    pub allow_credential_chain: bool,
    // on `COPY INTO xx FROM 's3://xxx?ak=?&sk=?'`, the URL(ExternalLocation) will be treated as an temporary stage.
    pub is_temporary: bool,
    pub file_format_params: FileFormatParams,
    // todo(yangxiufeng): not used, remove it later.
    pub copy_options: CopyOptions,
    pub comment: String,
    /// TODO(xuanwo): stage doesn't have this info anymore, remove it.
    pub number_of_files: u64,
    pub creator: Option<UserIdentity>,
    pub created_on: DateTime<Utc>,
}

impl StageInfo {
    /// Create a new internal stage.
    pub fn new_internal_stage(name: &str) -> StageInfo {
        StageInfo {
            stage_name: name.to_string(),
            stage_type: StageType::Internal,
            ..Default::default()
        }
    }

    pub fn new_external_stage(storage: StorageParams, is_temporary: bool) -> StageInfo {
        StageInfo {
            stage_name: format!("{storage}"),
            stage_type: StageType::External,
            is_temporary,
            stage_params: StageParams { storage },
            ..Default::default()
        }
    }

    /// Create a new user stage.
    pub fn new_user_stage(tenant: &Tenant, user: &str, stage_id: Option<u64>) -> StageInfo {
        StageInfo {
            stage_name: user.to_string(),
            stage_type: StageType::User,
            user_stage: stage_id.map(|id| UserStageLocation {
                tenant: tenant.tenant_name().to_string(),
                id,
            }),
            ..Default::default()
        }
    }

    /// Update user stage with stage name.
    pub fn with_stage_name(mut self, name: &str) -> StageInfo {
        self.stage_name = name.to_string();
        self
    }

    pub fn with_allow_credential_chain(mut self, allow: bool) -> StageInfo {
        self.allow_credential_chain = allow;
        self
    }

    /// Whether `name` can be used as one directory component of a stage prefix,
    /// e.g. a user name that backs the user stage `@~`.
    pub fn is_valid_prefix_name(name: &str) -> bool {
        !(name.is_empty() || name == "." || name == ".." || name.contains('/'))
    }

    /// Get the prefix of stage.
    ///
    /// Use this function to get the prefix of this stage in the data operator.
    ///
    /// # Notes
    ///
    /// This function should never be called on external stage because it's meanless. Something must be wrong.
    pub fn stage_prefix(&self) -> String {
        match self.stage_type {
            StageType::LegacyInternal => format!("/stage/{}/", self.stage_name),
            StageType::External => {
                unreachable!("stage_prefix should never be called on external stage, must be a bug")
            }
            StageType::Internal => format!("/stage/internal/{}/", self.stage_name),
            StageType::User => match &self.user_stage {
                // Keep this outside /stage/, where a legacy named stage can own any directory.
                Some(location) => format!(
                    "/user_stage/{}/{}/{}/",
                    utf8_percent_encode(&location.tenant, STAGE_PATH_COMPONENT),
                    utf8_percent_encode(&self.stage_name, STAGE_PATH_COMPONENT),
                    location.id,
                ),
                None => format!("/stage/user/{}/", self.stage_name),
            },
        }
    }
}

#[derive(Default, Debug, Clone, PartialEq, Eq)]
pub struct StageFile {
    pub path: String,
    pub size: u64,
    pub md5: Option<String>,
    pub last_modified: DateTime<Utc>,
    pub creator: Option<UserIdentity>,
    pub etag: Option<String>,
}
