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
use std::fmt::Display;
use std::fmt::Formatter;
use std::str::FromStr;

use databend_common_meta_app_storage::StorageParams;
use itertools::Itertools;

// use the uncommon usage of Pascal Case level name
// to partially avoid the feature of serfig that can not override with the default value.
// see https://github.com/Xuanwo/serfig/issues/23 for detail.
pub const CONFIG_DEFAULT_LOG_LEVEL: &str = "Warn,databend_=Info,openraft=Info";

/// Config for logging.
#[derive(Clone, Debug, PartialEq, Eq, Default, serde::Serialize)]
pub struct Config {
    pub file: FileConfig,
    pub stderr: StderrConfig,
    pub otlp: OTLPConfig,
    pub query: QueryLogConfig,
    pub profile: ProfileLogConfig,
    pub structlog: StructLogConfig,
    pub tracing: TracingConfig,
    pub history: HistoryConfig,
}

impl Config {
    /// new_testing is used for create a Config suitable for testing.
    pub fn new_testing() -> Self {
        Self {
            file: FileConfig {
                on: true,
                level: "WARN,databend=DEBUG,openraft=DEBUG".to_string(),
                dir: "./.databend/logs".to_string(),
                format: LogFormat::Text,
                limit: 48,
                max_size: 4294967296,
            },
            stderr: StderrConfig {
                on: true,
                level: "WARN".to_string(),
                format: LogFormat::Text,
            },
            ..Default::default()
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct FileConfig {
    pub on: bool,
    pub level: String,
    pub dir: String,
    pub format: LogFormat,
    pub limit: usize,
    pub max_size: usize,
}

impl Display for FileConfig {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "enabled={}, level='{}', dir={}, format={}, limit={}, max_file_size={}",
            self.on, self.level, self.dir, self.format, self.limit, self.max_size
        )
    }
}

impl Default for FileConfig {
    fn default() -> Self {
        Self {
            on: true,
            level: CONFIG_DEFAULT_LOG_LEVEL.to_string(),
            dir: "./.databend/logs".to_string(),
            format: LogFormat::Json,
            limit: 48,
            max_size: 4294967296,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct StderrConfig {
    pub on: bool,
    pub level: String,
    pub format: LogFormat,
}

impl Display for StderrConfig {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "enabled={}, level={}, format={}",
            self.on, self.level, self.format,
        )
    }
}

impl Default for StderrConfig {
    fn default() -> Self {
        Self {
            on: false,
            level: CONFIG_DEFAULT_LOG_LEVEL.to_string(),
            format: LogFormat::Text,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct OTLPConfig {
    pub on: bool,
    pub level: String,
    pub endpoint: OTLPEndpointConfig,
}

impl Display for OTLPConfig {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "enabled={}, level={}, endpoint={}",
            self.on, self.level, self.endpoint
        )
    }
}

impl Default for OTLPConfig {
    fn default() -> Self {
        Self {
            on: false,
            level: CONFIG_DEFAULT_LOG_LEVEL.to_string(),
            endpoint: OTLPEndpointConfig::default(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct QueryLogConfig {
    pub on: bool,
    pub dir: String,
    pub otlp: Option<OTLPEndpointConfig>,
}

impl Display for QueryLogConfig {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "enabled={}, dir={}", self.on, self.dir)?;
        if let Some(endpoint) = &self.otlp {
            write!(f, ", otlp={}", endpoint)?;
        }
        Ok(())
    }
}

impl Default for QueryLogConfig {
    fn default() -> Self {
        Self {
            on: false,
            dir: "".to_string(),
            otlp: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct ProfileLogConfig {
    pub on: bool,
    pub dir: String,
    pub otlp: Option<OTLPEndpointConfig>,
}

impl Display for ProfileLogConfig {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "enabled={}, dir={}", self.on, self.dir)?;
        if let Some(endpoint) = &self.otlp {
            write!(f, ", otlp={}", endpoint)?;
        }
        Ok(())
    }
}

impl Default for ProfileLogConfig {
    fn default() -> Self {
        Self {
            on: false,
            dir: "".to_string(),
            otlp: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct StructLogConfig {
    pub on: bool,
    pub dir: String,
}

impl Display for StructLogConfig {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "enabled={}, dir={}", self.on, self.dir)
    }
}

impl Default for StructLogConfig {
    fn default() -> Self {
        Self {
            on: false,
            dir: "".to_string(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct TracingConfig {
    pub on: bool,
    pub capture_log_level: String,
    pub otlp: OTLPEndpointConfig,
}

impl Display for TracingConfig {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "enabled={}, capture_log_level={}, otlp={}",
            self.on, self.capture_log_level, self.otlp
        )
    }
}

impl Default for TracingConfig {
    fn default() -> Self {
        Self {
            on: false,
            capture_log_level: CONFIG_DEFAULT_LOG_LEVEL.to_string(),
            otlp: OTLPEndpointConfig::default(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogFormat {
    Text,
    Json,
    Identical,
}

impl Display for LogFormat {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        match self {
            LogFormat::Text => write!(f, "text"),
            LogFormat::Json => write!(f, "json"),
            LogFormat::Identical => write!(f, "identical"),
        }
    }
}

impl serde::Serialize for LogFormat {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where S: serde::Serializer {
        serializer.serialize_str(match self {
            LogFormat::Text => "text",
            LogFormat::Json => "json",
            LogFormat::Identical => "identical",
        })
    }
}

impl<'de> serde::Deserialize<'de> for LogFormat {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where D: serde::Deserializer<'de> {
        let format = String::deserialize(deserializer)?;
        format.parse().map_err(serde::de::Error::custom)
    }
}

impl FromStr for LogFormat {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "text" => Ok(LogFormat::Text),
            "json" => Ok(LogFormat::Json),
            "identical" => Ok(LogFormat::Identical),
            _ => Err(format!("unknown log format: {}", s)),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum OTLPProtocol {
    Http,
    #[default]
    Grpc,
}

impl Display for OTLPProtocol {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        match self {
            OTLPProtocol::Http => write!(f, "http"),
            OTLPProtocol::Grpc => write!(f, "grpc"),
        }
    }
}

impl serde::Serialize for OTLPProtocol {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where S: serde::Serializer {
        serializer.serialize_str(match self {
            OTLPProtocol::Http => "http",
            OTLPProtocol::Grpc => "grpc",
        })
    }
}

impl<'de> serde::Deserialize<'de> for OTLPProtocol {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where D: serde::Deserializer<'de> {
        let protocol = String::deserialize(deserializer)?;
        match protocol.as_str() {
            "http" => Ok(OTLPProtocol::Http),
            "grpc" => Ok(OTLPProtocol::Grpc),
            _ => Err(serde::de::Error::custom(format!(
                "unknown protocol: {}",
                protocol
            ))),
        }
    }
}

impl From<OTLPProtocol> for logforth::append::opentelemetry::OpentelemetryWireProtocol {
    fn from(protocol: OTLPProtocol) -> Self {
        match protocol {
            OTLPProtocol::Http => {
                logforth::append::opentelemetry::OpentelemetryWireProtocol::HttpBinary
            }
            OTLPProtocol::Grpc => logforth::append::opentelemetry::OpentelemetryWireProtocol::Grpc,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct OTLPEndpointConfig {
    pub endpoint: String,
    pub protocol: OTLPProtocol,
    pub labels: BTreeMap<String, String>,
}

impl Display for OTLPEndpointConfig {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        let labels = self
            .labels
            .iter()
            .map(|(k, v)| format!("{}:{}", k, v))
            .collect::<Vec<_>>()
            .join(",");
        write!(
            f,
            "[endpoint={}, protocol={}, labels={}]",
            self.endpoint, self.protocol, labels
        )
    }
}

impl Default for OTLPEndpointConfig {
    fn default() -> Self {
        Self {
            endpoint: "http://127.0.0.1:4317".to_string(),
            protocol: OTLPProtocol::Grpc,
            labels: BTreeMap::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct HistoryConfig {
    pub on: bool,
    pub log_only: bool,
    pub interval: usize,
    pub stage_name: String,
    pub level: String,
    pub retention_interval: usize,
    pub tables: Vec<HistoryTableConfig>,
    pub internal_tables: Vec<HistoryTableConfig>,
    pub storage_params: Option<StorageParams>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct HistoryTableConfig {
    pub table_name: String,
    pub retention: Option<usize>,
    pub invisible: bool,
}

impl Display for HistoryConfig {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "enabled={}, log_only={}, interval={}, stage_name={}, level={}, retention_interval={}, tables=[{}], internal_tables=[{}], storage_params={}",
            self.enabled(),
            self.log_only,
            self.interval,
            self.stage_name,
            self.level,
            self.retention_interval,
            self.tables
                .iter()
                .map(|f| match f.retention {
                    Some(retention) => format!("{}({retention} hours)", f.table_name),
                    None => format!("{}(default)", f.table_name),
                })
                .join(", "),
            self.internal_tables
                .iter()
                .map(|f| match f.retention {
                    Some(retention) => format!("{}({retention} hours)", f.table_name),
                    None => format!("{}(default)", f.table_name),
                })
                .join(", "),
            self.storage_params
                .as_ref()
                .map_or("None".to_string(), |p| p.to_string())
        )
    }
}

impl Default for HistoryConfig {
    fn default() -> Self {
        Self {
            on: false,
            interval: 2,
            log_only: false,
            // The default value of stage name uses an uuid to avoid conflicts with existing stages
            stage_name: "log_1f93b76af0bd4b1d8e018667865fbc65".to_string(),
            level: "INFO".to_string(),
            // Trigger the retention task every 24 hours
            retention_interval: 24,
            tables: vec![],
            internal_tables: vec![],
            storage_params: None,
        }
    }
}

impl Default for HistoryTableConfig {
    fn default() -> Self {
        Self {
            table_name: "".to_string(),
            retention: None,
            invisible: false,
        }
    }
}

impl HistoryConfig {
    pub fn enabled(&self) -> bool {
        self.on || !self.internal_tables.is_empty()
    }

    pub fn enabled_tables(&self) -> impl Iterator<Item = &HistoryTableConfig> {
        self.tables
            .iter()
            .filter(|_| self.on)
            .chain(self.internal_tables.iter())
    }

    pub fn transforms_enabled(&self) -> bool {
        (self.on && !self.log_only) || !self.internal_tables.is_empty()
    }

    pub fn transform_tables(&self) -> impl Iterator<Item = &HistoryTableConfig> {
        self.tables
            .iter()
            .filter(|_| self.on && !self.log_only)
            .chain(self.internal_tables.iter())
    }

    pub fn is_table_enabled(&self, table_name: &str) -> bool {
        self.enabled_tables()
            .any(|table| table.table_name.eq_ignore_ascii_case(table_name))
    }

    /// Whether user queries must not read `system_history.<table_name>`.
    ///
    /// Internal tables (e.g. `lineage_history`) follow their own flag. Without `on`, the user
    /// has not enabled system history, so every other table is invisible regardless of its
    /// `invisible` flag: such a table exists only as a source of an internal table
    /// (`log_history` feeds `lineage_history`) or is left over from an earlier enablement.
    pub fn is_invisible(&self, table_name: &str) -> bool {
        let find = |tables: &[HistoryTableConfig]| {
            tables
                .iter()
                .find(|table| table.table_name.eq_ignore_ascii_case(table_name))
                .map(|table| table.invisible)
        };
        if let Some(invisible) = find(&self.internal_tables) {
            return invisible;
        }
        if !self.on {
            return true;
        }
        find(&self.tables).unwrap_or(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(name: &str, invisible: bool) -> HistoryTableConfig {
        HistoryTableConfig {
            table_name: name.to_string(),
            retention: None,
            invisible,
        }
    }

    #[test]
    fn test_history_table_invisible() {
        // Lineage on, system history off: only the internal table is visible, even when
        // `log_history` is listed with `invisible = false`.
        let lineage_only = HistoryConfig {
            on: false,
            tables: vec![table("log_history", false), table("query_history", false)],
            internal_tables: vec![table("lineage_history", false)],
            ..Default::default()
        };
        assert!(!lineage_only.is_invisible("lineage_history"));
        assert!(!lineage_only.is_invisible("LINEAGE_HISTORY"));
        assert!(lineage_only.is_invisible("log_history"));
        assert!(lineage_only.is_invisible("query_history"));

        // System history on: the explicit flag decides; unlisted tables stay visible.
        let history_on = HistoryConfig {
            on: true,
            tables: vec![table("log_history", true), table("query_history", false)],
            internal_tables: vec![table("lineage_history", false)],
            ..Default::default()
        };
        assert!(history_on.is_invisible("LOG_HISTORY"));
        assert!(!history_on.is_invisible("query_history"));
        assert!(!history_on.is_invisible("profile_history"));
        assert!(!history_on.is_invisible("lineage_history"));
    }
}
