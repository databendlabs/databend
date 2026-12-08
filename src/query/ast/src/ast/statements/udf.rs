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

use databend_common_ast_visit_derive::Walk;
use databend_common_ast_visit_derive::WalkMut;
use databend_common_ast_visit_derive::write;
use derive_visitor::Drive;
use derive_visitor::DriveMut;
use itertools::Itertools;

use crate::ast::CreateOption;
use crate::ast::Expr;
use crate::ast::FormatResult;
use crate::ast::Identifier;
use crate::ast::SqlFormat;
use crate::ast::SqlWriter;
use crate::ast::TypeName;
use crate::ast::format::impl_display_by_sql_format;
use crate::ast::quote::QuotedString;
use crate::ast::write_comma_separated_list;

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub enum UDFArgs {
    Types(Vec<TypeName>),
    NameWithTypes(Vec<(Identifier, TypeName)>),
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub enum LambdaUDFParams {
    Names(Vec<Identifier>),
    NameWithTypes(Vec<(Identifier, TypeName)>),
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub enum UDFDefinition {
    LambdaUDF {
        parameters: LambdaUDFParams,
        definition: Box<Expr>,
    },
    UDFServer {
        external_access_integrations: Vec<Identifier>,
        arg_types: UDFArgs,
        return_type: TypeName,
        address: String,
        handler: String,
        headers: BTreeMap<String, String>,
        language: String,
        immutable: Option<bool>,
    },
    UDFScript {
        external_access_integrations: Vec<Identifier>,
        arg_types: UDFArgs,
        return_type: TypeName,
        code: String,
        imports: Vec<String>,
        packages: Vec<String>,
        handler: String,
        language: String,
        runtime_version: String,
        immutable: Option<bool>,
    },
    UDAFServer {
        arg_types: UDFArgs,
        state_fields: Vec<UDAFStateField>,
        return_type: TypeName,
        address: String,
        headers: BTreeMap<String, String>,
        language: String,
    },
    UDAFScript {
        external_access_integrations: Vec<Identifier>,
        arg_types: UDFArgs,
        state_fields: Vec<UDAFStateField>,
        return_type: TypeName,
        imports: Vec<String>,
        packages: Vec<String>,
        code: String,
        language: String,
        runtime_version: String,
    },
    UDTFSql {
        arg_types: Vec<(Identifier, TypeName)>,
        return_types: Vec<(Identifier, TypeName)>,
        sql: String,
    },
    UDTFServer {
        arg_types: Vec<(Identifier, TypeName)>,
        return_types: Vec<(Identifier, TypeName)>,
        address: String,
        handler: String,
        headers: BTreeMap<String, String>,
        language: String,
        immutable: Option<bool>,
    },
    ScalarUDF {
        arg_types: Vec<(Identifier, TypeName)>,
        definition: String,
        return_type: TypeName,
    },
}

impl LambdaUDFParams {
    pub fn names_iter(&self) -> Box<dyn Iterator<Item = &Identifier> + '_> {
        match self {
            LambdaUDFParams::Names(names) => Box::new(names.iter()),
            LambdaUDFParams::NameWithTypes(name_with_types) => {
                Box::new(name_with_types.iter().map(|(name, _)| name))
            }
        }
    }
}

impl UDFArgs {
    pub fn len(&self) -> usize {
        match self {
            UDFArgs::Types(types) => types.len(),
            UDFArgs::NameWithTypes(name_with_types) => name_with_types.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn types_iter(&self) -> Box<dyn Iterator<Item = &TypeName> + '_> {
        match self {
            UDFArgs::Types(types) => Box::new(types.iter()),
            UDFArgs::NameWithTypes(name_with_types) => {
                Box::new(name_with_types.iter().map(|(_, ty)| ty))
            }
        }
    }
}

impl SqlFormat for LambdaUDFParams {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            LambdaUDFParams::Names(names) => {
                write_comma_separated_list(f, names)?;
            }
            LambdaUDFParams::NameWithTypes(name_with_types) => {
                write_comma_separated_list(
                    f,
                    name_with_types
                        .iter()
                        .map(|(name, ty)| NameWithType(name, ty)),
                )?;
            }
        }
        Ok(())
    }
}

impl SqlFormat for UDFArgs {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            UDFArgs::Types(types) => {
                write_comma_separated_list(f, types)?;
            }
            UDFArgs::NameWithTypes(name_with_types) => {
                write_comma_separated_list(
                    f,
                    name_with_types
                        .iter()
                        .map(|(name, ty)| NameWithType(name, ty)),
                )?;
            }
        }
        Ok(())
    }
}

impl SqlFormat for UDFDefinition {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            UDFDefinition::LambdaUDF {
                parameters,
                definition,
            } => {
                write!(f, "AS ({parameters}")?;
                write!(f, ") -> {definition}")?;
            }
            UDFDefinition::UDFServer {
                external_access_integrations,
                arg_types,
                return_type,
                address,
                handler,
                headers,
                language,
                immutable,
            } => {
                write!(f, "( {arg_types}")?;
                write!(f, " ) RETURNS {return_type} LANGUAGE {language}")?;
                if let Some(immutable) = immutable {
                    if *immutable {
                        write!(f, " IMMUTABLE")?;
                    } else {
                        write!(f, " VOLATILE")?;
                    }
                }
                write!(f, " HANDLER = '{handler}'")?;
                if !headers.is_empty() {
                    write!(f, " HEADERS = (")?;
                    for (i, (key, value)) in headers.iter().enumerate() {
                        if i > 0 {
                            write!(f, ", ")?;
                        }
                        write!(f, "'{key}' = '{value}'")?;
                    }
                    write!(f, ")")?;
                }
                write!(f, " ADDRESS = '{address}'")?;
                if !external_access_integrations.is_empty() {
                    write!(f, " EXTERNAL_ACCESS_INTEGRATIONS = (")?;
                    write_comma_separated_list(f, external_access_integrations)?;
                    write!(f, ")")?;
                }
            }
            UDFDefinition::UDFScript {
                external_access_integrations,
                arg_types,
                return_type,
                code,
                handler,
                language,
                runtime_version: _,
                imports,
                packages,
                immutable,
            } => {
                write!(f, "( {arg_types}")?;
                let imports = imports
                    .iter()
                    .map(|s| QuotedString(s, '\'').to_string())
                    .join(",");
                let packages = packages
                    .iter()
                    .map(|s| QuotedString(s, '\'').to_string())
                    .join(",");
                write!(f, " ) RETURNS {return_type} LANGUAGE {language}")?;
                if let Some(immutable) = immutable {
                    if *immutable {
                        write!(f, " IMMUTABLE")?;
                    } else {
                        write!(f, " VOLATILE")?;
                    }
                }
                write!(
                    f,
                    " IMPORTS = ({}) PACKAGES = ({}) HANDLER = '{handler}' AS $$\n{code}\n$$",
                    imports, packages
                )?;
                if !external_access_integrations.is_empty() {
                    write!(f, " EXTERNAL_ACCESS_INTEGRATIONS = (")?;
                    write_comma_separated_list(f, external_access_integrations)?;
                    write!(f, ")")?;
                }
            }
            UDFDefinition::UDAFServer {
                arg_types,
                state_fields: state_types,
                return_type,
                address,
                headers,
                language,
            } => {
                write!(f, "( {arg_types}")?;
                write!(f, " ) STATE {{ ")?;
                write_comma_separated_list(f, state_types)?;
                write!(f, " }} RETURNS {return_type} LANGUAGE {language}")?;
                if !headers.is_empty() {
                    write!(f, " HEADERS = (")?;
                    for (i, (key, value)) in headers.iter().enumerate() {
                        if i > 0 {
                            write!(f, ", ")?;
                        }
                        write!(f, "'{key}' = '{value}'")?;
                    }
                    write!(f, ")")?;
                }
                write!(f, " ADDRESS = '{address}'")?;
            }
            UDFDefinition::UDTFSql {
                arg_types,
                return_types,
                sql,
            } => {
                write!(f, "(")?;
                write_comma_separated_list(
                    f,
                    arg_types.iter().map(|(name, ty)| NameWithType(name, ty)),
                )?;
                write!(f, ") RETURNS TABLE (")?;
                write_comma_separated_list(
                    f,
                    return_types.iter().map(|(name, ty)| NameWithType(name, ty)),
                )?;
                write!(f, ") AS $$\n{sql}\n$$")?;
            }
            UDFDefinition::UDTFServer {
                arg_types,
                return_types,
                address,
                handler,
                headers,
                language,
                immutable,
            } => {
                write!(f, "(")?;
                write_comma_separated_list(
                    f,
                    arg_types.iter().map(|(name, ty)| NameWithType(name, ty)),
                )?;
                write!(f, ") RETURNS TABLE (")?;
                write_comma_separated_list(
                    f,
                    return_types.iter().map(|(name, ty)| NameWithType(name, ty)),
                )?;
                write!(f, ") LANGUAGE {language}")?;
                if let Some(immutable) = immutable {
                    if *immutable {
                        write!(f, " IMMUTABLE")?;
                    } else {
                        write!(f, " VOLATILE")?;
                    }
                }
                write!(f, " HANDLER = '{handler}'")?;
                if !headers.is_empty() {
                    write!(f, " HEADERS = (")?;
                    for (i, (key, value)) in headers.iter().enumerate() {
                        if i > 0 {
                            write!(f, ", ")?;
                        }
                        write!(f, "'{key}' = '{value}'")?;
                    }
                    write!(f, ")")?;
                }
                write!(f, " ADDRESS = '{address}'")?;
            }
            UDFDefinition::ScalarUDF {
                arg_types,
                definition,
                return_type,
            } => {
                write!(f, "(")?;
                write_comma_separated_list(
                    f,
                    arg_types.iter().map(|(name, ty)| NameWithType(name, ty)),
                )?;
                write!(f, ") RETURNS {return_type} AS $$\n{definition}\n$$")?;
            }
            UDFDefinition::UDAFScript {
                external_access_integrations,
                arg_types,
                state_fields: state_types,
                return_type,
                code,
                language,
                runtime_version: _,
                imports,
                packages,
            } => {
                let imports = imports
                    .iter()
                    .map(|s| QuotedString(s, '\'').to_string())
                    .join(",");
                let packages = packages
                    .iter()
                    .map(|s| QuotedString(s, '\'').to_string())
                    .join(",");

                write!(f, "( {arg_types}")?;
                write!(f, " ) STATE {{ ")?;
                write_comma_separated_list(f, state_types)?;
                write!(
                    f,
                    " }} RETURNS {return_type} LANGUAGE {language} IMPORTS = ({}) PACKAGES = ({}) AS $$\n{code}\n$$",
                    imports, packages
                )?;
                if !external_access_integrations.is_empty() {
                    write!(f, " EXTERNAL_ACCESS_INTEGRATIONS = (")?;
                    write_comma_separated_list(f, external_access_integrations)?;
                    write!(f, ")")?;
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct UDAFStateField {
    pub name: Identifier,
    pub type_name: TypeName,
}

impl SqlFormat for UDAFStateField {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "{} {}", self.name, self.type_name)?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct CreateUDFStmt {
    pub create_option: CreateOption,
    pub udf_name: Identifier,
    pub description: Option<String>,
    pub definition: UDFDefinition,
}

impl SqlFormat for CreateUDFStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "CREATE")?;
        if let CreateOption::CreateOrReplace = self.create_option {
            write!(f, " OR REPLACE")?;
        }
        write!(f, " FUNCTION")?;
        if let CreateOption::CreateIfNotExists = self.create_option {
            write!(f, " IF NOT EXISTS")?;
        }
        write!(f, " {} {}", self.udf_name, self.definition)?;
        if let Some(description) = &self.description {
            write!(f, " DESC = '{description}'")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct AlterUDFStmt {
    pub udf_name: Identifier,
    pub description: Option<String>,
    pub definition: UDFDefinition,
}

impl SqlFormat for AlterUDFStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "ALTER FUNCTION")?;
        write!(f, " {} {}", self.udf_name, self.definition)?;
        if let Some(description) = &self.description {
            write!(f, " DESC = '{description}'")?;
        }
        Ok(())
    }
}

impl_display_by_sql_format!(
    LambdaUDFParams,
    UDFArgs,
    UDFDefinition,
    UDAFStateField,
    CreateUDFStmt,
    AlterUDFStmt,
);

/// `<name> <type>`, an argument or a column of a UDF.
struct NameWithType<'a>(&'a Identifier, &'a TypeName);

impl SqlFormat for NameWithType<'_> {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "{} {}", self.0, self.1)
    }
}
