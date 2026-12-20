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

//! The bearer token metactl sends to the admin HTTP API of databend-meta.

use std::path::PathBuf;

use anyhow::bail;
use clap::Args;
use databend_meta::Secret;
use serde::Deserialize;
use serde::Serialize;

use crate::grpc_client_auth::read_secret_file;

// Command-line input for the admin API token. Not a doc comment: clap applies
// a flattened `Args` struct's doc comment as the binary's `about` text.
//
// The token is read from a file only, as the gRPC password is, so that it
// never shows up in a process listing.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq, Args)]
#[serde(default)]
pub struct AdminTokenArgs {
    /// File containing the bearer token sent to the admin HTTP API.
    #[clap(long = "admin-token-file", value_name = "PATH", global = true)]
    admin_token_file: Option<PathBuf>,
}

impl AdminTokenArgs {
    /// Loads the admin API token: `None` when no file is given, so that no
    /// token is sent, as before the admin API could require one.
    pub fn load(&self) -> anyhow::Result<Option<Secret>> {
        let Some(path) = &self.admin_token_file else {
            return Ok(None);
        };
        let token = read_secret_file(path, "admin API token")?;
        if token.is_empty() {
            bail!("admin API token must not be empty");
        }
        Ok(Some(Secret::new(token)))
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use tempfile::tempdir;

    use super::AdminTokenArgs;

    const TOKEN: &str = "metactl-token-for-tests-0000000000000000";

    #[test]
    fn test_load_token_from_file() -> anyhow::Result<()> {
        let temp_dir = tempdir()?;
        let token_file = temp_dir.path().join("admin-token");
        fs::write(&token_file, format!("{TOKEN}\r\n"))?;
        let args = AdminTokenArgs {
            admin_token_file: Some(token_file),
        };

        let token = args.load()?.expect("a token file gives a token");

        assert_eq!(token.expose(), TOKEN, "the line break is not part of it");
        let debug = format!("{token:?}");
        assert!(!debug.contains(TOKEN), "Debug must not show the token");
        Ok(())
    }

    #[test]
    fn test_no_token_file_sends_no_token() -> anyhow::Result<()> {
        let token = AdminTokenArgs::default().load()?;

        assert!(token.is_none());
        Ok(())
    }

    #[test]
    fn test_reject_empty_token_file() -> anyhow::Result<()> {
        let temp_dir = tempdir()?;
        let token_file = temp_dir.path().join("admin-token");
        fs::write(&token_file, "\n")?;
        let args = AdminTokenArgs {
            admin_token_file: Some(token_file),
        };

        let error = args.load().unwrap_err();

        assert_eq!(error.to_string(), "admin API token must not be empty");
        Ok(())
    }
}
