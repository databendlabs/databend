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
use std::collections::HashSet;
use std::str::FromStr;

use databend_common_ast_visit_derive::write;
use derive_visitor::Drive;
use derive_visitor::DriveMut;
use percent_encoding::percent_decode_str;
use url::Url;

use crate::ParseError;
use crate::Result;
use crate::ast::Expr;
use crate::ast::FormatResult;
use crate::ast::Hint;
use crate::ast::Identifier;
use crate::ast::Query;
use crate::ast::SelectTarget;
use crate::ast::SqlFormat;
use crate::ast::SqlWriter;
use crate::ast::With;
use crate::ast::WithOptions;
use crate::ast::format::impl_display_by_sql_format;
use crate::ast::quote::QuotedString;
use crate::ast::write_comma_separated_list;
use crate::ast::write_comma_separated_map;
use crate::ast::write_comma_separated_string_list;
use crate::ast::write_comma_separated_string_map;
use crate::ast::write_dot_separated_list;
use crate::parser::mask::mask_url;

/// CopyIntoTableStmt is the parsed statement of `COPY into <table> from <location>`.
///
/// ## Examples
///
/// ```sql
/// COPY INTO table from s3://bucket/path/to/x.csv
/// ```
#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct CopyIntoTableStmt {
    pub with: Option<With>,
    pub src: CopyIntoTableSource,
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub table: Identifier,
    pub dst_columns: Option<Vec<Identifier>>,

    pub hints: Option<Hint>,

    pub file_format: FileFormatOptions,

    // files to load
    pub files: Option<Vec<String>>,
    pub pattern: Option<LiteralStringOrVariable>,

    pub options: CopyIntoTableOptions,
}

impl CopyIntoTableStmt {
    pub fn apply_option(
        &mut self,
        opt: CopyIntoTableOption,
    ) -> std::result::Result<(), &'static str> {
        match opt {
            CopyIntoTableOption::Files(v) => self.files = Some(v),
            CopyIntoTableOption::Pattern(v) => self.pattern = Some(v),
            CopyIntoTableOption::FileFormat(v) => self.file_format = v,
            CopyIntoTableOption::SizeLimit(v) => self.options.size_limit = v,
            CopyIntoTableOption::MaxFiles(v) => self.options.max_files = v,
            CopyIntoTableOption::SplitSize(v) => self.options.split_size = v,
            CopyIntoTableOption::Purge(v) => self.options.purge = v,
            CopyIntoTableOption::Force(v) => self.options.force = v,
            CopyIntoTableOption::DisableVariantCheck(v) => self.options.disable_variant_check = v,
            CopyIntoTableOption::ReturnFailedOnly(v) => self.options.return_failed_only = v,
            CopyIntoTableOption::OnError(v) => self.options.on_error = OnErrorMode::from_str(&v)?,
            CopyIntoTableOption::ColumnMatchMode(v) => {
                self.options.column_match_mode = Some(ColumnMatchMode::from_str(&v)?)
            }
            CopyIntoTableOption::SchemaEvolution(v) => self.options.schema_evolution = Some(v),
            CopyIntoTableOption::SortedByClusterKey(v) => self.options.sorted_by_cluster_key = v,
        }
        Ok(())
    }
}

impl SqlFormat for CopyIntoTableStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        if let Some(cte) = &self.with {
            write!(f, "WITH {} ", cte)?;
        }
        write!(f, "COPY")?;
        if let Some(hints) = &self.hints {
            write!(f, "{} ", hints)?;
        }

        write!(f, " INTO ")?;
        write_dot_separated_list(
            f,
            self.catalog
                .iter()
                .chain(self.database.iter())
                .chain(Some(&self.table)),
        )?;

        if let Some(columns) = &self.dst_columns {
            write!(f, "(")?;
            for (i, column) in columns.iter().enumerate() {
                if i > 0 {
                    write!(f, ",")?;
                }
                write!(f, "{}", column)?;
            }
            write!(f, ")")?;
        }
        write!(f, " FROM {}", self.src)?;

        if let Some(files) = &self.files {
            write!(f, " FILES = (")?;
            write_comma_separated_string_list(f, files)?;
            write!(f, " )")?;
        }

        if let Some(pattern) = &self.pattern {
            write!(f, " PATTERN = {}", pattern)?;
        }

        if !self.file_format.is_empty() {
            write!(f, " FILE_FORMAT = ({})", self.file_format)?;
        }
        write!(f, " {}", self.options)?;
        Ok(())
    }
}

#[derive(
    serde::Serialize, serde::Deserialize, Debug, Clone, Default, PartialEq, Drive, DriveMut, Eq,
)]
pub struct CopyIntoTableOptions {
    pub on_error: OnErrorMode,
    pub max_files: usize,
    pub force: bool,
    pub purge: bool,
    pub disable_variant_check: bool,
    pub return_failed_only: bool,
    pub column_match_mode: Option<ColumnMatchMode>,
    pub schema_evolution: Option<CopySchemaEvolutionOptions>,
    /// The rows of each input file are declared to be sorted by the target table's cluster key.
    #[serde(default)]
    pub sorted_by_cluster_key: bool,

    // not used for now
    pub size_limit: usize,
    pub split_size: usize,
    pub validation_mode: String,
}

#[derive(
    serde::Serialize, serde::Deserialize, Debug, Clone, Default, PartialEq, Drive, DriveMut, Eq,
)]
pub struct CopySchemaEvolutionOptions {
    pub sample_files: Option<usize>,
    pub sample_records_per_file: Option<usize>,
    pub sample_total_records: Option<usize>,
}

impl CopyIntoTableOptions {
    fn parse_uint(k: &str, v: &String) -> std::result::Result<usize, String> {
        usize::from_str(v).map_err(|e| format!("can not parse {}={} as uint: {}", k, v, e))
    }
    fn parse_bool(k: &str, v: &String) -> std::result::Result<bool, String> {
        bool::from_str(v).map_err(|e| format!("can not parse {}={} as bool: {}", k, v, e))
    }

    pub fn set_column_match_mode(&mut self, mode: ColumnMatchMode) {
        self.column_match_mode = Some(mode);
    }

    pub fn apply(
        &mut self,
        opts: &BTreeMap<String, String>,
        ignore_unknown: bool,
    ) -> std::result::Result<(), String> {
        if opts.is_empty() {
            return Ok(());
        }
        for (k, v) in opts.iter() {
            match k.as_str() {
                "on_error" => {
                    let on_error = OnErrorMode::from_str(v)?;
                    self.on_error = on_error;
                }
                "column_match_mode" => {
                    let column_match_mode = ColumnMatchMode::from_str(v)?;
                    self.column_match_mode = Some(column_match_mode);
                }
                "size_limit" => {
                    self.size_limit = Self::parse_uint(k, v)?;
                }
                "max_files" => {
                    self.max_files = Self::parse_uint(k, v)?;
                }
                "split_size" => {
                    self.split_size = Self::parse_uint(k, v)?;
                }
                "purge" => {
                    self.purge = Self::parse_bool(k, v)?;
                }
                "disable_variant_check" => {
                    self.disable_variant_check = Self::parse_bool(k, v)?;
                }
                "return_failed_only" => {
                    self.return_failed_only = Self::parse_bool(k, v)?;
                }
                _ => {
                    if !ignore_unknown {
                        return Err(format!("Unknown stage copy option {}", k));
                    }
                }
            }
        }
        Ok(())
    }
}

impl SqlFormat for CopyIntoTableOptions {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        if !self.validation_mode.is_empty() {
            write!(f, "VALIDATION_MODE = {}", self.validation_mode)?;
        }

        if self.size_limit != 0 {
            write!(f, " SIZE_LIMIT = {}", self.size_limit)?;
        }

        if self.max_files != 0 {
            write!(f, " MAX_FILES = {}", self.max_files)?;
        }

        if self.split_size != 0 {
            write!(f, " SPLIT_SIZE = {}", self.split_size)?;
        }

        write!(f, " PURGE = {}", self.purge)?;
        write!(f, " FORCE = {}", self.force)?;
        write!(f, " DISABLE_VARIANT_CHECK = {}", self.disable_variant_check)?;
        write!(f, " ON_ERROR = {}", self.on_error)?;
        write!(f, " RETURN_FAILED_ONLY = {}", self.return_failed_only)?;
        if let Some(mode) = &self.column_match_mode {
            write!(f, " COLUMN_MATCH_MODE = {}", mode)?;
        }
        if let Some(schema_evolution) = &self.schema_evolution {
            write!(f, " SCHEMA_EVOLUTION = ({schema_evolution})")?;
        }
        if self.sorted_by_cluster_key {
            write!(f, " SORTED_BY_CLUSTER_KEY = true")?;
        }
        Ok(())
    }
}

impl SqlFormat for CopySchemaEvolutionOptions {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        let mut opts = BTreeMap::new();
        if let Some(sample_files) = self.sample_files {
            opts.insert("sample_files", sample_files.to_string());
        }
        if let Some(sample_records_per_file) = self.sample_records_per_file {
            opts.insert(
                "sample_records_per_file",
                sample_records_per_file.to_string(),
            );
        }
        if let Some(sample_total_records) = self.sample_total_records {
            opts.insert("sample_total_records", sample_total_records.to_string());
        }
        write_comma_separated_map(f, &opts)
    }
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Drive, DriveMut, Eq)]
pub struct CopyIntoLocationOptions {
    pub single: bool,
    pub max_file_size: usize,
    pub detailed_output: bool,
    pub use_raw_path: bool,
    pub include_query_id: bool,
    pub overwrite: bool,
}

#[derive(
    serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Drive, DriveMut, Eq, Default,
)]
pub struct CopyIntoLocationOptionsRaw {
    pub single: Option<bool>,
    pub max_file_size: Option<usize>,
    pub detailed_output: Option<bool>,
    pub use_raw_path: Option<bool>,
    pub include_query_id: Option<bool>,
    pub overwrite: Option<bool>,
}

impl CopyIntoLocationOptionsRaw {
    pub fn with_defaults(&self) -> CopyIntoLocationOptions {
        let defaults = CopyIntoLocationOptions::default();
        CopyIntoLocationOptions {
            single: self.single.unwrap_or(defaults.single),
            max_file_size: self.max_file_size.unwrap_or(defaults.max_file_size),
            detailed_output: self.detailed_output.unwrap_or(defaults.detailed_output),
            use_raw_path: self.use_raw_path.unwrap_or(defaults.use_raw_path),
            include_query_id: self.include_query_id.unwrap_or(defaults.include_query_id),
            overwrite: self.overwrite.unwrap_or(defaults.overwrite),
        }
    }
}

impl Default for CopyIntoLocationOptions {
    fn default() -> Self {
        Self {
            single: Default::default(),
            max_file_size: Default::default(),
            detailed_output: false,
            use_raw_path: false,
            include_query_id: true,
            overwrite: false,
        }
    }
}

/// CopyIntoLocationStmt is the parsed statement of `COPY into <location>  from <table> ...`
#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct CopyIntoLocationStmt {
    pub with: Option<With>,
    pub hints: Option<Hint>,
    pub src: CopyIntoLocationSource,
    pub dst: FileLocation,
    pub partition_by: Option<Expr>,
    pub file_format: FileFormatOptions,
    pub options: CopyIntoLocationOptionsRaw,
}

impl SqlFormat for CopyIntoLocationStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        if let Some(cte) = &self.with {
            write!(f, "WITH {} ", cte)?;
        }
        write!(f, "COPY")?;
        if let Some(hints) = &self.hints {
            write!(f, "{} ", hints)?;
        }
        write!(f, " INTO {}", self.dst)?;
        write!(f, " FROM {}", self.src)?;
        if let Some(partition_by) = &self.partition_by {
            write!(f, " PARTITION BY ({partition_by})")?;
        }

        if !self.file_format.is_empty() {
            write!(f, " FILE_FORMAT = ({})", self.file_format)?;
        }
        if let Some(single) = self.options.single {
            write!(f, " SINGLE = {single}")?;
        }
        if let Some(max_file_size) = self.options.max_file_size {
            write!(f, " MAX_FILE_SIZE = {max_file_size}")?;
        }
        if let Some(detailed_output) = self.options.detailed_output {
            write!(f, " DETAILED_OUTPUT = {detailed_output}")?;
        }
        if let Some(include_query_id) = self.options.include_query_id {
            write!(f, " INCLUDE_QUERY_ID = {include_query_id}")?;
        }
        if let Some(use_raw_path) = self.options.use_raw_path {
            write!(f, " USE_RAW_PATH = {use_raw_path}")?;
        }
        if let Some(overwrite) = self.options.overwrite {
            write!(f, " OVERWRITE = {overwrite}")?;
        }

        Ok(())
    }
}

impl CopyIntoLocationStmt {
    pub fn apply_option(&mut self, opt: CopyIntoLocationOption) {
        match opt {
            CopyIntoLocationOption::FileFormat(v) => self.file_format = v,
            CopyIntoLocationOption::Single(v) => self.options.single = Some(v),
            CopyIntoLocationOption::MaxFileSize(v) => self.options.max_file_size = Some(v),
            CopyIntoLocationOption::DetailedOutput(v) => self.options.detailed_output = Some(v),
            CopyIntoLocationOption::IncludeQueryID(v) => self.options.include_query_id = Some(v),
            CopyIntoLocationOption::UseRawPath(v) => self.options.use_raw_path = Some(v),
            CopyIntoLocationOption::OverWrite(v) => self.options.overwrite = Some(v),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub enum CopyIntoTableSource {
    Location(FileLocation),
    /// Load with Transform
    /// limited to `(SELECT ... FROM <location>)`
    Query {
        select_list: Vec<SelectTarget>,
        from: FileLocation,
        // no need to support this, for compatible only
        alias_name: Option<Identifier>,
    },
}

impl SqlFormat for CopyIntoTableSource {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            CopyIntoTableSource::Location(location) => write!(f, "{location}"),
            CopyIntoTableSource::Query {
                select_list,
                from,
                alias_name,
            } => {
                write!(f, "(SELECT ")?;
                write_comma_separated_list(f, select_list)?;
                write!(f, " FROM {from}")?;
                if let Some(a) = alias_name {
                    write!(f, " AS {}", a.name)?;
                }
                write!(f, ")")?;
                Ok(())
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub enum CopyIntoLocationSource {
    Query(Box<Query>),
    /// it will be rewritten as `(SELECT * FROM table)`
    Table {
        catalog: Option<Identifier>,
        database: Option<Identifier>,
        table: Identifier,
        with_options: Option<WithOptions>,
    },
}

impl SqlFormat for CopyIntoLocationSource {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            CopyIntoLocationSource::Query(query) => {
                write!(f, "({query})")
            }
            CopyIntoLocationSource::Table {
                catalog,
                database,
                table,
                with_options,
            } => {
                write_dot_separated_list(
                    f,
                    catalog.iter().chain(database.iter()).chain(Some(table)),
                )?;
                if let Some(with_options) = with_options {
                    write!(f, " {with_options}")?;
                }
                Ok(())
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub struct Connection {
    #[drive(skip)]
    visited_keys: HashSet<String>,
    pub conns: BTreeMap<String, String>,
}

impl Connection {
    pub fn new(conns: BTreeMap<String, String>) -> Self {
        Self {
            visited_keys: HashSet::new(),
            conns,
        }
    }

    pub fn mask(&self) -> Self {
        let mut conns = BTreeMap::new();
        for (k, v) in &self.conns {
            conns.insert(k.to_string(), mask_string(v));
        }
        Self {
            visited_keys: self.visited_keys.clone(),
            conns,
        }
    }

    /// Mask credentials only, keeping options such as `endpoint_url` and
    /// `region` readable. Only options known to be safe are kept, so an option
    /// added later is masked until it is listed here.
    pub fn mask_secrets(&self) -> Self {
        let conns = self
            .conns
            .iter()
            .map(|(k, v)| {
                let v = match k.to_lowercase().as_str() {
                    // URLs may embed userinfo or query credentials.
                    "endpoint_url" | "name_node" => mask_endpoint(v),
                    "region"
                    | "role_arn"
                    | "aws_role_arn"
                    | "enable_virtual_host_style"
                    | "disable_list_batch"
                    | "https"
                    | "user_name"
                    | "repo_type"
                    | "revision" => v.clone(),
                    _ => mask_string(v),
                };
                (k.clone(), v)
            })
            .collect();
        Self {
            visited_keys: self.visited_keys.clone(),
            conns,
        }
    }

    pub fn get(&mut self, key: &str) -> Option<&String> {
        self.visited_keys.insert(key.to_string());
        self.conns.get(key)
    }

    pub fn check(&self) -> Result<()> {
        let conn_keys = HashSet::from_iter(self.conns.keys().cloned());
        let diffs: Vec<String> = conn_keys
            .difference(&self.visited_keys)
            .map(|x| x.to_string())
            .collect();

        if !diffs.is_empty() {
            return Err(ParseError(
                None,
                format!(
                    "connection params invalid: expected [{}], got [{}]",
                    self.visited_keys
                        .iter()
                        .cloned()
                        .collect::<Vec<_>>()
                        .join(","),
                    diffs.join(",")
                ),
            ));
        }
        Ok(())
    }
}

impl SqlFormat for Connection {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        if !self.conns.is_empty() {
            write!(f, " CONNECTION = ( ")?;
            write_comma_separated_string_map(f, &self.conns)?;
            write!(f, " )")?;
        }
        Ok(())
    }
}

/// Mask a string by showing first 2 and last 2 characters.
/// For values with 4 or fewer characters, fully mask.
fn mask_string(s: &str) -> String {
    let chars: Vec<char> = s.chars().collect();
    if chars.len() <= 4 {
        "***".to_string()
    } else {
        let head: String = chars[..2].iter().collect();
        let tail: String = chars[chars.len() - 2..].iter().collect();
        format!("{}***{}", head, tail)
    }
}

/// Mask the credentials of an endpoint, which may omit its scheme: binders
/// accept `host?token=...` by prepending `https://`. Endpoints that still do
/// not parse as URLs are masked as a whole.
fn mask_endpoint(s: &str) -> String {
    const SCHEME: &str = "https://";
    let prefixed = !s.contains("://");
    let url = if prefixed {
        format!("{SCHEME}{s}")
    } else {
        s.to_string()
    };
    if Url::parse(&url).is_err() {
        return mask_string(s);
    }
    let masked = mask_url(&url, false);
    if !prefixed {
        masked
    } else if masked == url {
        s.to_string()
    } else {
        masked.strip_prefix(SCHEME).unwrap_or(&masked).to_string()
    }
}

/// UriLocation (a.k.a external location) can be used in `INTO` or `FROM`.
///
/// For examples: `'s3://example/path/to/dir' CONNECTION = (AWS_ACCESS_ID="admin" AWS_SECRET_KEY="admin")`
#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub struct UriLocation {
    pub protocol: String,
    pub name: String,
    pub path: String,
    pub connection: Connection,
}

impl UriLocation {
    fn invalid_uri_hint(uri: &str) -> Option<&'static str> {
        if uri.starts_with('/') {
            Some("local filesystem paths must use fs:///path/ instead of /path/")
        } else if uri.starts_with("file://") {
            Some("local filesystem paths must use fs:///path/ instead of file:///path/")
        } else if uri.starts_with("fs://") && !uri.starts_with("fs:///") {
            Some("fs locations must start with fs:///")
        } else {
            None
        }
    }

    pub fn new(
        protocol: String,
        name: String,
        path: String,
        conns: BTreeMap<String, String>,
    ) -> Self {
        Self {
            protocol,
            name,
            path,
            connection: Connection::new(conns),
        }
    }

    pub fn from_uri(uri: String, conns: BTreeMap<String, String>) -> Result<Self> {
        if let Some(message) = Self::invalid_uri_hint(&uri) {
            return Err(ParseError(None, message.to_string()));
        }

        // fs location is not a valid url, let's check it in advance.
        if let Some(path) = uri.strip_prefix("fs://") {
            return Ok(UriLocation::new(
                "fs".to_string(),
                "".to_string(),
                path.to_string(),
                BTreeMap::default(),
            ));
        }

        let parsed =
            Url::parse(&uri).map_err(|e| ParseError(None, format!("invalid uri {}", e)))?;

        let protocol = parsed.scheme().to_string();

        let name = parsed
            .host_str()
            .map(|hostname| {
                if let Some(port) = parsed.port() {
                    format!("{}:{}", hostname, port)
                } else {
                    hostname.to_string()
                }
            })
            .ok_or_else(|| ParseError(None, "invalid uri".to_string()))?;

        let path = if parsed.path().is_empty() {
            "/".to_string()
        } else {
            percent_decode_str(parsed.path())
                .decode_utf8_lossy()
                .to_string()
        };

        Ok(Self {
            protocol,
            name,
            path,
            connection: Connection::new(conns),
        })
    }

    pub fn mask(&self) -> Self {
        Self {
            connection: self.connection.mask(),
            ..self.clone()
        }
    }
}

impl SqlFormat for UriLocation {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "'{}://{}{}'", self.protocol, self.name, self.path)?;
        write!(f, "{}", self.connection)?;
        Ok(())
    }
}

/// StageLocation (a.k.a internal and external stage) can be used
/// in `INTO` or `FROM`.
///
/// For examples:
///
/// - internal stage: `@internal_stage/path/to/dir/`
/// - external stage: `@s3_external_stage/path/to/dir/`
///
/// UriLocation (a.k.a external location) can be used in `INTO` or `FROM`.
///
/// For examples: `'s3://example/path/to/dir' CONNECTION = (AWS_ACCESS_ID="admin" AWS_SECRET_KEY="admin")`
#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub enum FileLocation {
    Stage(String),
    Uri(UriLocation),
}

impl SqlFormat for FileLocation {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            FileLocation::Uri(loc) => {
                write!(f, "{}", loc)
            }
            FileLocation::Stage(loc) => {
                write!(f, "'@{}'", loc)
            }
        }
    }
}

/// Used when we want to allow use variable for options etc.
/// Other expr is not necessary, because
/// 1. we can always create a variable that can be used directly.
/// 2. columns can not be referred.
///
/// Can extend to all type of Literals if needed later.
#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub enum LiteralStringOrVariable {
    Literal(String),
    Variable(String),
}

impl SqlFormat for LiteralStringOrVariable {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            LiteralStringOrVariable::Literal(s) => {
                write!(f, "'{s}'")
            }
            LiteralStringOrVariable::Variable(s) => {
                write!(f, "${s}")
            }
        }
    }
}

pub enum CopyIntoTableOption {
    Files(Vec<String>),
    Pattern(LiteralStringOrVariable),
    FileFormat(FileFormatOptions),
    SizeLimit(usize),
    MaxFiles(usize),
    SplitSize(usize),
    Purge(bool),
    Force(bool),
    DisableVariantCheck(bool),
    ReturnFailedOnly(bool),
    OnError(String),
    ColumnMatchMode(String),
    SchemaEvolution(CopySchemaEvolutionOptions),
    SortedByClusterKey(bool),
}

pub enum CopyIntoLocationOption {
    FileFormat(FileFormatOptions),
    MaxFileSize(usize),
    Single(bool),
    IncludeQueryID(bool),
    UseRawPath(bool),
    DetailedOutput(bool),
    OverWrite(bool),
}

#[derive(Clone, Debug, PartialEq, Eq, Default, Drive, DriveMut)]
pub struct FileFormatOptions {
    pub options: BTreeMap<String, FileFormatValue>,
}

impl FileFormatOptions {
    pub fn is_empty(&self) -> bool {
        self.options.is_empty()
    }
}

impl SqlFormat for FileFormatOptions {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write_comma_separated_map(f, &self.options)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Drive, DriveMut)]
pub enum FileFormatValue {
    Keyword(String),
    Bool(bool),
    U64(u64),
    String(String),
    StringList(Vec<String>),
}

impl FileFormatValue {
    pub fn to_meta_value(&self) -> String {
        match self {
            FileFormatValue::Keyword(v) => v.clone(),
            FileFormatValue::Bool(v) => v.to_string(),
            FileFormatValue::U64(v) => v.to_string(),
            FileFormatValue::String(v) => v.clone(),
            FileFormatValue::StringList(v) => serde_json::to_string(v).unwrap(),
        }
    }
}

impl SqlFormat for FileFormatValue {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            FileFormatValue::Keyword(v) => write!(f, "{v}"),
            FileFormatValue::Bool(v) => write!(f, "{v}"),
            FileFormatValue::U64(v) => write!(f, "{v}"),
            FileFormatValue::String(v) => {
                write!(f, "{}", QuotedString(v, '\''))
            }
            FileFormatValue::StringList(v) => {
                write!(f, "(")?;
                for (i, s) in v.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{}", QuotedString(s, '\''))?;
                }
                write!(f, ")")
            }
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Drive, DriveMut, Eq)]
pub enum OnErrorMode {
    Continue,
    SkipFileNum(u64),
    AbortNum(u64),
}

impl Default for OnErrorMode {
    fn default() -> Self {
        Self::AbortNum(1)
    }
}

impl SqlFormat for OnErrorMode {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            OnErrorMode::Continue => {
                write!(f, "continue")
            }
            OnErrorMode::SkipFileNum(n) => {
                if *n <= 1 {
                    write!(f, "skipfile")
                } else {
                    write!(f, "skipfile_{}", n)
                }
            }
            OnErrorMode::AbortNum(n) => {
                if *n <= 1 {
                    write!(f, "abort")
                } else {
                    write!(f, "abort_{}", n)
                }
            }
        }
    }
}

const ERROR_MODE_MSG: &str =
    "OnError must one of {{ CONTINUE | SKIP_FILE | SKIP_FILE_<num> | ABORT | ABORT_<num> }}";
impl FromStr for OnErrorMode {
    type Err = &'static str;

    fn from_str(s: &str) -> std::result::Result<Self, &'static str> {
        match s.to_uppercase().as_str() {
            "" | "ABORT" => Ok(OnErrorMode::AbortNum(1)),
            "CONTINUE" => Ok(OnErrorMode::Continue),
            "SKIP_FILE" => Ok(OnErrorMode::SkipFileNum(1)),
            v => {
                if v.starts_with("ABORT_") {
                    let num_str = v.replace("ABORT_", "");
                    let nums = num_str.parse::<u64>();
                    match nums {
                        Ok(n) if n < 1 => Err(ERROR_MODE_MSG),
                        Ok(n) => Ok(OnErrorMode::AbortNum(n)),
                        Err(_) => Err(ERROR_MODE_MSG),
                    }
                } else {
                    let num_str = v.replace("SKIP_FILE_", "");
                    let nums = num_str.parse::<u64>();
                    match nums {
                        Ok(n) if n < 1 => Err(ERROR_MODE_MSG),
                        Ok(n) => Ok(OnErrorMode::SkipFileNum(n)),
                        Err(_) => Err(ERROR_MODE_MSG),
                    }
                }
            }
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Drive, DriveMut, Eq)]
pub enum ColumnMatchMode {
    CaseSensitive,
    CaseInsensitive,
    Position,
}

impl SqlFormat for ColumnMatchMode {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            ColumnMatchMode::CaseSensitive => write!(f, "CASE_SENSITIVE"),
            ColumnMatchMode::CaseInsensitive => write!(f, "CASE_INSENSITIVE"),
            ColumnMatchMode::Position => write!(f, "POSITION"),
        }
    }
}

const COLUMN_MATCH_MODE_MSG: &str =
    "ColumnMatchMode must be one of {{ CASE_SENSITIVE | CASE_INSENSITIVE | POSITION }}";
impl FromStr for ColumnMatchMode {
    type Err = &'static str;

    fn from_str(s: &str) -> std::result::Result<Self, &'static str> {
        match s.to_uppercase().as_str() {
            "CASE_SENSITIVE" => Ok(Self::CaseSensitive),
            "CASE_INSENSITIVE" => Ok(Self::CaseInsensitive),
            "POSITION" => Ok(Self::Position),
            _ => Err(COLUMN_MATCH_MODE_MSG),
        }
    }
}

impl_display_by_sql_format!(
    CopyIntoTableStmt,
    CopyIntoTableOptions,
    CopySchemaEvolutionOptions,
    CopyIntoLocationStmt,
    CopyIntoTableSource,
    CopyIntoLocationSource,
    Connection,
    UriLocation,
    FileLocation,
    LiteralStringOrVariable,
    FileFormatOptions,
    FileFormatValue,
    OnErrorMode,
    ColumnMatchMode,
);
