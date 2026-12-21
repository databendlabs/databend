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

use std::future::Future;
use std::path::Path;
use std::path::PathBuf;
use std::time::Instant;

use clap::Parser;
use futures_util::StreamExt;
use futures_util::stream;
use rand::Rng;
use rand::distributions::Alphanumeric;
use sqllogictest::DBOutput;
use sqllogictest::Record;
use sqllogictest::Runner;
use sqllogictest::default_validator;
use sqllogictest::parse_file;

use crate::arg::SqlLogicTestArgs;
use crate::client::Client;
use crate::client::ClientType;
use crate::client::HttpClient;
use crate::client::MySQLClient;
use crate::diagnostics::capture_failure_diagnostics;
use crate::error::DSqlLogicTestError;
use crate::error::Result;
use crate::hook::Hooks;
use crate::report::ErrorRecord;
use crate::report::RunReport;
use crate::settings_matrix::SettingsGroup;
use crate::settings_matrix::collect_settings_passes;
use crate::util::ColumnType;
use crate::util::collect_test_files;
use crate::util::column_type_validator;
use crate::util::set_lenient_column_types;

mod arg;
mod client;
mod diagnostics;
mod error;
mod hook;
mod report;
mod settings_matrix;
mod util;

const HANDLER_MYSQL: &str = "mysql";
const HANDLER_HTTP: &str = "http";

pub struct Databend {
    client: Client,
}

impl Databend {
    pub fn create(client: Client) -> Self {
        Databend { client }
    }
    pub fn client_name(&self) -> &str {
        self.client.engine_name()
    }
}

#[async_trait::async_trait]
impl sqllogictest::AsyncDB for Databend {
    type Error = DSqlLogicTestError;
    type ColumnType = ColumnType;

    async fn run(&mut self, sql: &str) -> Result<DBOutput<Self::ColumnType>> {
        self.client.query(sql).await
    }

    async fn shutdown(&mut self) {}

    fn engine_name(&self) -> &str {
        self.client.engine_name()
    }
}

#[tokio::main]
pub async fn main() -> Result<()> {
    env_logger::init();

    println!(
        "Run sqllogictests with args: {}",
        std::env::args().skip(1).collect::<Vec<String>>().join(" ")
    );
    let args = SqlLogicTestArgs::parse();
    set_lenient_column_types(args.skip_column_type_check);
    let handlers = match &args.handlers {
        Some(handlers) => handlers
            .iter()
            .map(|handler| match handler.as_str() {
                HANDLER_MYSQL => Ok((HANDLER_MYSQL, ClientType::MySQL)),
                HANDLER_HTTP => Ok((HANDLER_HTTP, ClientType::Http)),
                _ => Err(format!("Unknown test handler: {handler}").into()),
            })
            .collect::<Result<Vec<_>>>()?,
        None => vec![
            (HANDLER_MYSQL, ClientType::MySQL),
            (HANDLER_HTTP, ClientType::Http),
        ],
    };
    let files = collect_test_files(&args)?;
    let hooks = Hooks::discover(Path::new(&args.suites), &files)?;
    let hook_env = vec![(
        "DATABEND_SQLLOGICTEST_FORCE_LOAD",
        if args.force_load {
            "1".to_string()
        } else {
            "0".to_string()
        },
    )];
    let prepared_hooks = if args.bench {
        0
    } else {
        hooks.prepare(&hook_env)?
    };

    // Run every requested handler even if an earlier one fails. Errors are
    // aggregated and reported together at the end.
    let test_result = async {
        let mut failures: Vec<(String, DSqlLogicTestError)> = vec![];
        for (handler, client_type) in handlers {
            println!("{client_type} client starts to run with: {args:?}");
            if let Err(e) = run_suits(args.clone(), &files, client_type).await {
                println!("Handler {handler} failed: {e}");
                failures.push((handler.to_string(), e));
            }
        }
        match failures.len() {
            0 => Ok::<(), DSqlLogicTestError>(()),
            1 => Err(failures.pop().unwrap().1),
            _ => Err(DSqlLogicTestError::SelfError(format!(
                "{} handlers failed: {}",
                failures.len(),
                failures
                    .iter()
                    .map(|(h, e)| format!("[{h}] {e}"))
                    .collect::<Vec<_>>()
                    .join("; ")
            ))),
        }
    }
    .await;

    let cleanup_result = hooks.cleanup(prepared_hooks, &hook_env);
    match (test_result, cleanup_result) {
        (Err(test_error), Err(cleanup_error)) => Err(DSqlLogicTestError::SelfError(format!(
            "{test_error}; hook cleanup failed: {cleanup_error}"
        ))),
        (Err(test_error), Ok(())) => Err(test_error),
        (Ok(()), Err(cleanup_error)) => Err(cleanup_error),
        (Ok(()), Ok(())) => Ok(()),
    }
}

// Allocate once per file execution, not per connection or derived from its path.
// Re-running the same file in another CI job also gets an independent random name.
fn new_sandbox_name(enabled: bool) -> Option<String> {
    enabled.then(|| {
        rand::thread_rng()
            .sample_iter(&Alphanumeric)
            .take(16)
            .map(char::from)
            .collect()
    })
}

// Create new databend with client type
async fn create_databend(
    client_type: &ClientType,
    filename: &str,
    sandbox_name: Option<&str>,
    settings: Option<&SettingsGroup>,
) -> Result<Databend> {
    let mut client: Client;
    let args = SqlLogicTestArgs::parse();
    match client_type {
        ClientType::MySQL => {
            let mut mysql_client = MySQLClient::create(&args.database).await?;
            if args.bench {
                mysql_client.enable_bench();
            }
            client = Client::MySQL(mysql_client);
        }
        ClientType::Http => {
            client = Client::Http(HttpClient::create(args.port).await?);
        }
    }
    if let Some(sandbox_name) = sandbox_name {
        client.init_sandbox(sandbox_name).await?;
    }
    // Apply the `# run-with-settings:` pass before the first record so that a
    // test file's own `SET` still wins, while `UNSET` inside the file only
    // falls back to the server default (not to the pass setting) -- that is
    // the accepted trade-off of a session-level override.
    if let Some(settings) = settings {
        for stmt in settings.set_statements() {
            client.query(&stmt).await?;
        }
    }
    if args.debug {
        client.enable_debug();
    }

    match settings {
        Some(settings) => println!(
            "Running {} test for file: {} [settings: {}] ...",
            client_type, filename, settings
        ),
        None => println!("Running {} test for file: {} ...", client_type, filename),
    }
    Ok(Databend::create(client))
}

struct ScheduledFile {
    path: PathBuf,
    settings_passes: Vec<SettingsGroup>,
    work_units: usize,
}

fn order_files_for_execution(files: &mut [ScheduledFile], parallel: usize) {
    if parallel <= 1 {
        return;
    }
    // Start multi-pass / record-heavy files first (LPT scheduling) so a large file near the
    // end of alphabetical path order (e.g. `type_matrix/keyed_operators.test`) does not
    // straggle alone while all other worker slots sit idle.
    files.sort_by(|a, b| {
        b.work_units
            .cmp(&a.work_units)
            .then_with(|| a.path.cmp(&b.path))
    });
}

async fn run_suits(
    args: SqlLogicTestArgs,
    selected_paths: &[PathBuf],
    client_type: ClientType,
) -> Result<()> {
    // Todo: set validator to process regex
    let mut num_of_tests = 0;
    let mut files = Vec::with_capacity(selected_paths.len());
    let start = Instant::now();
    for suit_file in selected_paths.iter().cloned() {
        let records_in_file = parse_file::<ColumnType>(&suit_file)
            .map_err(|error| {
                DSqlLogicTestError::SelfError(format!(
                    "failed to parse {}: {error}",
                    suit_file.display()
                ))
            })?
            .len();
        // Each `# run-with-settings:` directive reruns the whole file once more.
        let settings_passes = collect_settings_passes(&suit_file)?;
        let work_units = records_in_file * (1 + settings_passes.len());
        num_of_tests += work_units;
        files.push(ScheduledFile {
            path: suit_file,
            settings_passes,
            work_units,
        });
    }
    let selected_files = files.len();

    if args.complete {
        for scheduled in files {
            let file = scheduled.path;
            let file_name = file.file_name().unwrap().to_str().unwrap().to_string();

            let col_separator = " ";
            let validator = default_validator;
            let sandbox_name = new_sandbox_name(args.enable_sandbox);
            let mut runner = Runner::new(|| async {
                create_databend(&client_type, &file_name, sandbox_name.as_deref(), None).await
            });
            // todo: The behavior of normalizer for multi line string is incorrect
            runner
                .update_test_file(
                    &file,
                    col_separator,
                    validator,
                    sqllogictest::default_normalizer,
                    column_type_validator,
                )
                .await
                .map_err(|error| {
                    DSqlLogicTestError::SelfError(format!(
                        "failed to update {}: {error}",
                        file.display()
                    ))
                })?;
        }
    } else {
        // Every file runs once with default settings, plus once per
        // `# run-with-settings:` directive. Files run in parallel, but the
        // passes of one file run sequentially: each pass gets its own sandbox
        // tenant, yet some state (e.g. internal stage storage paths) is not
        // tenant-scoped, so concurrent passes of the same file could pollute
        // each other.
        order_files_for_execution(&mut files, args.parallel);
        let mut tasks = Vec::with_capacity(files.len());
        for scheduled in &files {
            let client_type = client_type.clone();
            tasks.push(async move {
                let mut error_records = vec![];
                let passes =
                    std::iter::once(None).chain(scheduled.settings_passes.iter().map(Some));
                for settings in passes {
                    error_records.extend(
                        run_file_async(&client_type, args.bench, &scheduled.path, settings).await?,
                    );
                }
                Ok(error_records)
            });
        }
        let error_records = run_parallel_async(tasks).await;
        let report = RunReport::new(
            selected_files,
            num_of_tests,
            num_of_tests > 0,
            args.no_fail_fast,
            start.elapsed(),
            error_records,
        );
        println!("{}", report.render());

        if report.has_failures() {
            return Err(DSqlLogicTestError::SelfError(
                "sqllogictest failed".to_string(),
            ));
        }
    }
    let duration = start.elapsed();
    println!(
        "Run all tests[{}] using {} ms",
        num_of_tests,
        duration.as_millis()
    );

    Ok(())
}

async fn run_parallel_async(
    tasks: Vec<impl Future<Output = std::result::Result<Vec<ErrorRecord>, ErrorRecord>>>,
) -> Vec<ErrorRecord> {
    let args = SqlLogicTestArgs::parse();
    let jobs = tasks.len().clamp(1, args.parallel);
    let tasks = stream::iter(tasks).buffer_unordered(jobs);
    let no_fail_fast = args.no_fail_fast;
    if !no_fail_fast {
        tasks
            .filter_map(|result| async { result.err() })
            .collect()
            .await
    } else {
        let errors: Vec<Vec<ErrorRecord>> = tasks
            .filter_map(|result| async { result.ok() })
            .collect()
            .await;
        errors.into_iter().flatten().collect()
    }
}

async fn run_file_async(
    client_type: &ClientType,
    bench: bool,
    filename: impl AsRef<Path>,
    settings: Option<&SettingsGroup>,
) -> std::result::Result<Vec<ErrorRecord>, ErrorRecord> {
    let start = Instant::now();

    let mut error_records = vec![];
    let args = SqlLogicTestArgs::parse();
    let no_fail_fast = args.no_fail_fast;
    let sandbox_name = new_sandbox_name(args.enable_sandbox);
    let records = parse_file(&filename).unwrap();
    let filename = filename.as_ref().to_str().unwrap();
    // Failure reports name the pass so a settings-only failure is attributable.
    let pass_name = match settings {
        Some(settings) => format!("{filename} [settings: {settings}]"),
        None => filename.to_string(),
    };

    let mut runner = Runner::new(|| async {
        create_databend(client_type, filename, sandbox_name.as_deref(), settings).await
    });
    if !args.skip_column_type_check {
        runner.with_column_validator(column_type_validator);
    }
    for record in records.into_iter() {
        if let Record::Halt { .. } = record {
            break;
        }
        // Capture error record and continue to run next records
        if let Err(e) = runner.run_async(record).await {
            // Skip query result error in bench
            if bench
                && matches!(
                    e.kind(),
                    sqllogictest::TestErrorKind::QueryResultMismatch { .. }
                )
            {
                continue;
            }

            let diagnostics = capture_failure_diagnostics(&mut runner).await;
            let error_record = ErrorRecord::new(
                pass_name.clone(),
                e,
                diagnostics.query_id,
                diagnostics.non_default_settings,
            );

            if no_fail_fast {
                error_records.push(error_record);
            } else {
                return Err(error_record);
            }
        }
    }
    let run_file_status = match error_records.is_empty() {
        true => "✅",
        false => "❌",
    };

    if !SqlLogicTestArgs::parse().bench {
        println!(
            "Completed {} test for file: {} {} ({:?})",
            client_type,
            pass_name,
            run_file_status,
            start.elapsed(),
        );
    }
    Ok(error_records)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_files() -> Vec<ScheduledFile> {
        vec![
            ScheduledFile {
                path: PathBuf::from("a_small.test"),
                settings_passes: vec![],
                work_units: 10,
            },
            ScheduledFile {
                path: PathBuf::from("z_heavy.test"),
                settings_passes: vec![],
                work_units: 900,
            },
            ScheduledFile {
                path: PathBuf::from("m_medium.test"),
                settings_passes: vec![],
                work_units: 100,
            },
            ScheduledFile {
                path: PathBuf::from("b_medium.test"),
                settings_passes: vec![],
                work_units: 100,
            },
        ]
    }

    #[test]
    fn serial_execution_preserves_original_file_order() {
        let mut files = sample_files();
        order_files_for_execution(&mut files, 1);
        let paths: Vec<&Path> = files.iter().map(|f| f.path.as_path()).collect();
        assert_eq!(paths, vec![
            Path::new("a_small.test"),
            Path::new("z_heavy.test"),
            Path::new("m_medium.test"),
            Path::new("b_medium.test"),
        ]);
    }

    #[test]
    fn parallel_execution_schedules_heaviest_files_first() {
        let mut files = sample_files();
        order_files_for_execution(&mut files, 8);
        let paths: Vec<&Path> = files.iter().map(|f| f.path.as_path()).collect();
        assert_eq!(paths, vec![
            Path::new("z_heavy.test"),
            Path::new("b_medium.test"),
            Path::new("m_medium.test"),
            Path::new("a_small.test"),
        ]);
    }
}
