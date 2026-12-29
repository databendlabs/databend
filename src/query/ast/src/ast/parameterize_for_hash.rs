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

use derive_visitor::DriveMut;
use derive_visitor::VisitorMut;

use crate::ast::CopyIntoLocationStmt;
use crate::ast::CopyIntoTableSource;
use crate::ast::CopyIntoTableStmt;
use crate::ast::FileLocation;
use crate::ast::Literal;
use crate::ast::LiteralStringOrVariable;
use crate::ast::PresignLocation;
use crate::ast::PresignStmt;
use crate::ast::Statement;
use crate::ast::TableReference;
use crate::ast::split_stage_location;

pub(super) fn parameterize_for_hash(stmt: &mut Statement) {
    stmt.drive_mut(&mut ParameterizeQuery { in_export: false });
}

#[derive(VisitorMut)]
#[visitor(
    Literal(enter),
    CopyIntoTableStmt(enter),
    CopyIntoLocationStmt,
    TableReference(enter),
    PresignStmt(enter)
)]
struct ParameterizeQuery {
    in_export: bool,
}

impl ParameterizeQuery {
    fn enter_literal(&mut self, literal: &mut Literal) {
        *literal = Literal::Null;
    }

    // Stage names identify the data source; the path identifies a batch.
    fn stage_path(location: &mut String) {
        if let Some((name, _)) = split_stage_location(location) {
            *location = format!("{name}/?");
        }
    }

    fn location(location: &mut FileLocation) {
        match location {
            FileLocation::Stage(stage) => Self::stage_path(stage),
            FileLocation::Uri(uri) => {
                // The first path component identifies the HF repository or IPFS CID.
                uri.path = match uri.protocol.as_str() {
                    "hf" | "huggingface" | "ipfs" | "ipns" => {
                        let source = uri
                            .path
                            .trim_start_matches('/')
                            .split('/')
                            .next()
                            .unwrap_or_default();
                        format!("/{source}/?")
                    }
                    _ => "/?".into(),
                };
            }
        }
    }

    fn enter_copy_into_table_stmt(&mut self, stmt: &mut CopyIntoTableStmt) {
        let (CopyIntoTableSource::Location(from) | CopyIntoTableSource::Query { from, .. }) =
            &mut stmt.src;
        Self::location(from);
        Self::selectors(&mut stmt.files, &mut stmt.pattern);
    }

    fn selectors(files: &mut Option<Vec<String>>, pattern: &mut Option<LiteralStringOrVariable>) {
        // Treat the whole file list as one argument, independent of batch size.
        if let Some(files) = files {
            *files = vec!["?".into()];
        }
        if let Some(LiteralStringOrVariable::Literal(pattern)) = pattern {
            *pattern = "?".into();
        }
    }

    fn enter_copy_into_location_stmt(&mut self, stmt: &mut CopyIntoLocationStmt) {
        Self::location(&mut stmt.dst);
        self.in_export = true;
    }

    fn exit_copy_into_location_stmt(&mut self, _: &mut CopyIntoLocationStmt) {
        self.in_export = false;
    }

    fn enter_table_reference(&mut self, table: &mut TableReference) {
        if self.in_export
            && let TableReference::Location {
                location, options, ..
            } = table
        {
            Self::location(location);
            Self::selectors(&mut options.files, &mut options.pattern);
        }
    }

    fn enter_presign_stmt(&mut self, stmt: &mut PresignStmt) {
        let PresignLocation::StageLocation(stage) = &mut stmt.location;
        Self::stage_path(stage);
    }
}
