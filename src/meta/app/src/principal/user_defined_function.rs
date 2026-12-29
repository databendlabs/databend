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

use chrono::DateTime;
use chrono::Utc;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;

/// Returns a header map view with every value masked as `"***"` for safe Debug formatting.
pub fn masked_headers_for_debug(headers: &BTreeMap<String, String>) -> BTreeMap<&str, &str> {
    headers.keys().map(|k| (k.as_str(), "***")).collect()
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LambdaUDF {
    pub parameters: Vec<String>,
    pub definition: String,
}

#[derive(Clone, Eq, PartialEq)]
pub struct UDFServer {
    pub external_access_integrations: Vec<String>,
    pub address: String,
    pub handler: String,
    pub headers: BTreeMap<String, String>,
    pub language: String,
    pub arg_names: Vec<String>,
    pub arg_types: Vec<TableDataType>,
    pub return_type: TableDataType,
    pub immutable: Option<bool>,
}

impl Debug for UDFServer {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UDFServer")
            .field(
                "external_access_integrations",
                &self.external_access_integrations,
            )
            .field("address", &self.address)
            .field("handler", &self.handler)
            .field("headers", &masked_headers_for_debug(&self.headers))
            .field("language", &self.language)
            .field("arg_names", &self.arg_names)
            .field("arg_types", &self.arg_types)
            .field("return_type", &self.return_type)
            .field("immutable", &self.immutable)
            .finish()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UDFScript {
    pub external_access_integrations: Vec<String>,
    pub code: String,
    pub imports: Vec<String>,
    pub packages: Vec<String>,
    pub handler: String,
    pub language: String,
    pub arg_types: Vec<TableDataType>,
    pub return_type: TableDataType,
    pub runtime_version: String,
    pub immutable: Option<bool>,
}

#[derive(Clone, Eq, PartialEq)]
pub struct UDTFServer {
    pub address: String,
    pub handler: String,
    pub headers: BTreeMap<String, String>,
    pub language: String,
    pub arg_names: Vec<String>,
    pub arg_types: Vec<TableDataType>,
    pub return_types: Vec<(String, TableDataType)>,
    pub immutable: Option<bool>,
}

impl Debug for UDTFServer {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UDTFServer")
            .field("address", &self.address)
            .field("handler", &self.handler)
            .field("headers", &masked_headers_for_debug(&self.headers))
            .field("language", &self.language)
            .field("arg_names", &self.arg_names)
            .field("arg_types", &self.arg_types)
            .field("return_types", &self.return_types)
            .field("immutable", &self.immutable)
            .finish()
    }
}

/// User Defined Table Function (UDTF)
///
/// # Fields
/// - `arg_types`: arg name with data type
/// - `return_types`: return column name with data type
/// - `sql`: SQL implementing the UDTF
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UDTF {
    pub arg_types: Vec<(String, TableDataType)>,
    pub return_types: Vec<(String, TableDataType)>,
    pub sql: String,
}

/// User Defined Scalar Function (ScalarUDF)
///
/// # Fields
/// - `arg_types`: arg name with data type
/// - `return_type`: return data type
/// - `definition`: typically including the code or expression implementing the function logic
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScalarUDF {
    pub arg_types: Vec<(String, TableDataType)>,
    pub return_type: TableDataType,
    pub definition: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UDAFScript {
    pub external_access_integrations: Vec<String>,
    pub code: String,
    pub imports: Vec<String>,
    pub packages: Vec<String>,
    pub language: String,
    // aggregate function input types
    pub arg_types: Vec<TableDataType>,
    // aggregate function state fields
    pub state_fields: Vec<TableField>,
    pub return_type: TableDataType,
    pub runtime_version: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum UDFDefinition {
    LambdaUDF(LambdaUDF),
    UDFServer(UDFServer),
    UDFScript(UDFScript),
    UDAFScript(UDAFScript),
    UDTFServer(UDTFServer),
    UDTF(UDTF),
    ScalarUDF(ScalarUDF),
}

impl UDFDefinition {
    pub fn external_access_integrations(&self) -> &[String] {
        match self {
            Self::UDFServer(server) => &server.external_access_integrations,
            Self::UDFScript(script) => &script.external_access_integrations,
            Self::UDAFScript(script) => &script.external_access_integrations,
            _ => &[],
        }
    }

    pub fn category(&self) -> &str {
        match self {
            Self::LambdaUDF(_) => "LambdaUDF",
            Self::UDFServer(_) => "UDFServer",
            Self::UDFScript(_) => "UDFScript",
            Self::UDAFScript(_) => "UDAFScript",
            Self::UDTF(_) => "UDTF",
            Self::UDTFServer(_) => "UDTFServer",
            Self::ScalarUDF(_) => "ScalarUDF",
        }
    }

    pub fn is_aggregate(&self) -> bool {
        match self {
            Self::LambdaUDF(_) => false,
            Self::UDFServer(_) => false,
            Self::UDFScript(_) => false,
            Self::UDTF(_) => false,
            Self::UDTFServer(_) => false,
            Self::ScalarUDF(_) => false,
            Self::UDAFScript(_) => true,
        }
    }

    pub fn language(&self) -> &str {
        match self {
            Self::LambdaUDF(_) => "SQL",
            Self::UDTF(_) => "SQL",
            Self::ScalarUDF(_) => "SQL",
            Self::UDTFServer(x) => x.language.as_str(),
            Self::UDFServer(x) => x.language.as_str(),
            Self::UDFScript(x) => x.language.as_str(),
            Self::UDAFScript(x) => x.language.as_str(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UserDefinedFunction {
    pub name: String,
    pub description: String,
    pub definition: UDFDefinition,
    pub created_on: DateTime<Utc>,
    pub update_on: DateTime<Utc>,
}

impl UserDefinedFunction {
    pub fn create_lambda_udf(
        name: &str,
        parameters: Vec<String>,
        definition: &str,
        description: &str,
    ) -> Self {
        let now = Utc::now();
        Self {
            name: name.to_string(),
            description: description.to_string(),
            definition: UDFDefinition::LambdaUDF(LambdaUDF {
                parameters,
                definition: definition.to_string(),
            }),
            created_on: now,
            update_on: now,
        }
    }

    pub fn create_udf_server(
        name: &str,
        address: &str,
        handler: &str,
        headers: &BTreeMap<String, String>,
        language: &str,
        arg_names: Vec<String>,
        arg_types: Vec<TableDataType>,
        return_type: TableDataType,
        description: &str,
        immutable: Option<bool>,
    ) -> Self {
        let now = Utc::now();
        Self {
            name: name.to_string(),
            description: description.to_string(),
            definition: UDFDefinition::UDFServer(UDFServer {
                external_access_integrations: Vec::new(),
                address: address.to_string(),
                handler: handler.to_string(),
                headers: headers.clone(),
                language: language.to_string(),
                arg_names,
                arg_types,
                return_type,
                immutable,
            }),
            created_on: now,
            update_on: now,
        }
    }

    pub fn create_udf_script(
        name: &str,
        code: &str,
        handler: &str,
        language: &str,
        arg_types: Vec<TableDataType>,
        return_type: TableDataType,
        runtime_version: &str,
        description: &str,
        immutable: Option<bool>,
    ) -> Self {
        let now = Utc::now();
        Self {
            name: name.to_string(),
            description: description.to_string(),
            definition: UDFDefinition::UDFScript(UDFScript {
                external_access_integrations: vec![],
                code: code.to_string(),
                handler: handler.to_string(),
                language: language.to_string(),
                arg_types,
                return_type,
                runtime_version: runtime_version.to_string(),
                imports: vec![],
                packages: vec![],
                immutable,
            }),
            created_on: now,
            update_on: now,
        }
    }

    pub fn as_udtf_server(self) -> Option<UDTFServer> {
        if let UDFDefinition::UDTFServer(udtf_server) = self.definition {
            return Some(udtf_server);
        }
        None
    }
}

impl Display for UDFDefinition {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, " (")?;
        match self {
            UDFDefinition::LambdaUDF(LambdaUDF {
                parameters,
                definition,
            }) => {
                for (i, item) in parameters.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{item}")?;
                }
                write!(f, ") -> {definition}")?;
            }
            UDFDefinition::UDFServer(UDFServer {
                external_access_integrations,
                address,
                arg_names,
                arg_types,
                return_type,
                handler,
                headers,
                language,
                immutable,
            }) => {
                for (i, item) in arg_types.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{item}")?;
                    if !arg_names.is_empty() {
                        write!(f, " {}", arg_names[i])?;
                    }
                }
                write!(f, ") RETURNS {return_type} LANGUAGE {language}")?;
                if let Some(immutable) = immutable {
                    if *immutable {
                        write!(f, " IMMUTABLE")?;
                    } else {
                        write!(f, " VOLATILE")?;
                    }
                }
                write!(f, " HANDLER = {handler}")?;
                if !headers.is_empty() {
                    write!(f, " HEADERS = (")?;
                    for (i, (key, value)) in headers.iter().enumerate() {
                        if i > 0 {
                            write!(f, ", ")?;
                        }
                        write!(f, "{key} = {value}")?;
                    }
                    write!(f, ")")?;
                }
                write!(f, " ADDRESS = {address}")?;
                if !external_access_integrations.is_empty() {
                    write!(
                        f,
                        " EXTERNAL_ACCESS_INTEGRATIONS = ({})",
                        external_access_integrations.join(", ")
                    )?;
                }
            }
            UDFDefinition::UDFScript(UDFScript {
                external_access_integrations,
                code,
                arg_types,
                return_type,
                handler,
                language,
                runtime_version,
                imports,
                packages,
                immutable,
            }) => {
                for (i, item) in arg_types.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{item}")?;
                }
                write!(f, ") RETURNS {return_type} LANGUAGE {language}")?;
                if let Some(immutable) = immutable {
                    if *immutable {
                        write!(f, " IMMUTABLE")?;
                    } else {
                        write!(f, " VOLATILE")?;
                    }
                }
                write!(
                    f,
                    " IMPORTS = {imports:?} PACKAGES = {packages:?} RUNTIME_VERSION = {runtime_version} HANDLER = {handler} AS $${code}$$"
                )?;
                if !external_access_integrations.is_empty() {
                    write!(
                        f,
                        " EXTERNAL_ACCESS_INTEGRATIONS = ({})",
                        external_access_integrations.join(", ")
                    )?;
                }
            }
            UDFDefinition::UDAFScript(UDAFScript {
                external_access_integrations,
                code,
                arg_types,
                state_fields,
                return_type,
                language,
                runtime_version,
                imports,
                packages,
            }) => {
                for (i, item) in arg_types.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{item}")?;
                }
                write!(f, ") STATE {{ ")?;
                for (i, item) in state_fields.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{} {}", item.name(), item.data_type())?;
                }
                write!(
                    f,
                    " }} RETURNS {return_type} LANGUAGE {language} IMPORTS = {imports:?} PACKAGES = {packages:?} RUNTIME_VERSION = {runtime_version} AS $${code}$$"
                )?;
                if !external_access_integrations.is_empty() {
                    write!(
                        f,
                        " EXTERNAL_ACCESS_INTEGRATIONS = ({})",
                        external_access_integrations.join(", ")
                    )?;
                }
            }
            UDFDefinition::UDTF(UDTF {
                arg_types,
                return_types,
                sql,
            }) => {
                for (i, (name, ty)) in arg_types.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{name} {ty}")?;
                }
                write!(f, ") RETURNS (")?;
                for (i, (name, ty)) in return_types.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{name} {ty}")?;
                }
                write!(f, ") AS $${sql}$$")?;
            }
            UDFDefinition::UDTFServer(UDTFServer {
                address,
                handler,
                headers,
                language,
                arg_names,
                arg_types,
                return_types,
                immutable,
            }) => {
                for (i, (name, ty)) in arg_names.iter().zip(arg_types.iter()).enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{name} {ty}")?;
                }
                write!(f, ") RETURNS (")?;
                for (i, (name, ty)) in return_types.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{name} {ty}")?;
                }
                write!(f, ") LANGUAGE {language}")?;
                if let Some(immutable) = immutable {
                    if *immutable {
                        write!(f, " IMMUTABLE")?;
                    } else {
                        write!(f, " VOLATILE")?;
                    }
                }
                write!(f, " HANDLER = {handler}")?;
                if !headers.is_empty() {
                    write!(f, " HEADERS = (")?;
                    for (i, (key, value)) in headers.iter().enumerate() {
                        if i > 0 {
                            write!(f, ", ")?;
                        }
                        write!(f, "{key} = {value}")?;
                    }
                    write!(f, ")")?;
                }
                write!(f, " ADDRESS = {address}")?;
            }
            UDFDefinition::ScalarUDF(ScalarUDF {
                arg_types,
                return_type,
                definition,
            }) => {
                for (i, (name, ty)) in arg_types.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{name} {ty}")?;
                }
                write!(f, ") RETURNS {return_type} AS $${definition}$$")?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_debug_masks_headers() {
        let headers = BTreeMap::from([(
            "Authorization".to_string(),
            "Bearer super-secret".to_string(),
        )]);
        let udf = UDFServer {
            external_access_integrations: vec![],
            address: "https://udf.example.com".to_string(),
            handler: "h".to_string(),
            headers: headers.clone(),
            language: "python".to_string(),
            arg_names: vec![],
            arg_types: vec![],
            return_type: TableDataType::String,
            immutable: None,
        };
        let udtf = UDTFServer {
            address: "https://udf.example.com".to_string(),
            handler: "h".to_string(),
            headers,
            language: "python".to_string(),
            arg_names: vec![],
            arg_types: vec![],
            return_types: vec![],
            immutable: None,
        };

        for dbg in [format!("{udf:?}"), format!("{udtf:?}")] {
            assert!(dbg.contains("Authorization"), "{dbg}");
            assert!(dbg.contains("***"), "{dbg}");
            assert!(!dbg.contains("super-secret"), "{dbg}");
        }
    }
}
