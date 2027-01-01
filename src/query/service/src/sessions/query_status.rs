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

use std::time::Duration;
use std::time::Instant;

use bytesize::ByteSize;
use databend_common_base::base::ProgressValues;
use parking_lot::RwLock;

/// What a query is doing: the one source of the status that `SHOW PROCESSLIST`,
/// `system.processes`, and the admin API show.
///
/// The status is put together when it is read, so that its numbers are those of that moment
/// and a running pipeline has nothing to publish.
pub struct QueryStatus {
    state: RwLock<State>,
}

struct State {
    /// The step of a statement of several steps, from the outer to the inner one.
    scopes: Vec<String>,
    work: Option<Work>,
    message: String,
}

impl Default for QueryStatus {
    fn default() -> Self {
        Self {
            state: RwLock::new(State {
                scopes: Vec::new(),
                work: None,
                message: "null".to_string(),
            }),
        }
    }
}

impl QueryStatus {
    pub fn set_message(&self, message: &str) {
        self.state.write().message = message.to_string();
    }

    /// What was said about the last step says nothing about the new one.
    pub(super) fn push_scope(&self, scope: String) {
        let mut state = self.state.write();
        state.scopes.push(scope);
        state.message.clear();
    }

    pub(super) fn pop_scope(&self) {
        self.state.write().scopes.pop();
    }

    pub(super) fn set_work(&self, work: Option<Work>) {
        self.state.write().work = work;
    }

    pub fn render(&self, scan: ProgressValues, write: ProgressValues) -> String {
        let state = self.state.read();
        let mut parts = Vec::with_capacity(3);
        if let Some(work) = &state.work {
            parts.push(work.render(&scan, &write, work.started.elapsed()));
        }
        if !state.message.is_empty() {
            parts.push(state.message.clone());
        }
        let status = parts.join(" | ");
        match state.scopes.is_empty() {
            true => status,
            false => format!("[{}] {status}", state.scopes.join(" > "))
                .trim_end()
                .to_string(),
        }
    }
}

/// Blocks that the running step reads and writes, measured against the progress of the query
/// at its start.
pub struct Work {
    blocks: usize,
    /// 0 if only the workers know what they will do.
    rows: usize,
    scan: ProgressValues,
    write: ProgressValues,
    started: Instant,
}

impl Work {
    pub fn start(blocks: usize, rows: usize, scan: ProgressValues, write: ProgressValues) -> Self {
        Self {
            blocks,
            rows,
            scan,
            write,
            started: Instant::now(),
        }
    }

    fn render(&self, scan: &ProgressValues, write: &ProgressValues, elapsed: Duration) -> String {
        let read_rows = scan.rows.saturating_sub(self.scan.rows);
        let written_rows = write.rows.saturating_sub(self.write.rows);
        let iec = |now: usize, base: usize| {
            ByteSize::b(now.saturating_sub(base) as u64)
                .display()
                .iec()
                .to_string()
        };
        let seconds = |duration: Duration| {
            humantime::format_duration(Duration::from_secs(duration.as_secs())).to_string()
        };

        let mut parts = Vec::with_capacity(4);
        let mut eta = String::new();
        if self.rows > 0 {
            // Reading and writing a row are each half of its way.
            let done = (read_rows.min(self.rows) + written_rows.min(self.rows)) as f64
                / (2 * self.rows) as f64;
            parts.push(format!("{:.1}%", done * 100.0));
            parts.push(format!(
                "blocks={} rows={}/{}",
                self.blocks,
                read_rows.min(self.rows),
                self.rows
            ));
            if done > 0.0 && done < 1.0 && elapsed >= Duration::from_secs(2) {
                eta = format!(" eta={}", seconds(elapsed.mul_f64((1.0 - done) / done)));
            }
        } else {
            parts.push(format!("rows={read_rows}"));
        }
        parts.push(format!(
            "read={} write={}",
            iec(scan.bytes, self.scan.bytes),
            iec(write.bytes, self.write.bytes)
        ));
        parts.push(format!("elapsed={}{eta}", seconds(elapsed)));
        parts.join(" | ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn progress(rows: usize, bytes: usize) -> ProgressValues {
        ProgressValues { rows, bytes }
    }

    #[test]
    fn test_status_shows_step_work_and_message() {
        let status = QueryStatus::default();
        let render = || status.render(progress(150, 3 << 20), progress(0, 0));
        assert_eq!(render(), "null");

        status.set_message("Executing pipeline");
        status.push_scope("OPTIMIZE 1/3 COMPACT".to_string());
        assert_eq!(render(), "[OPTIMIZE 1/3 COMPACT]");

        status.set_work(Some(Work::start(
            4,
            100,
            progress(100, 1 << 20),
            progress(0, 0),
        )));
        status.set_message("begin commit");
        assert_eq!(
            render(),
            "[OPTIMIZE 1/3 COMPACT] 25.0% | blocks=4 rows=50/100 | read=2.0 MiB write=0 B | elapsed=0s | begin commit"
        );

        status.set_work(None);
        status.push_scope("t".to_string());
        assert_eq!(render(), "[OPTIMIZE 1/3 COMPACT > t]");
        status.pop_scope();
        status.pop_scope();
        status.set_message("done");
        assert_eq!(render(), "done");
    }

    #[test]
    fn test_work_estimates_the_rest() {
        let none = || progress(0, 0);
        let work = Work::start(2, 100, none(), none());
        let render = |read, written, secs| {
            work.render(
                &progress(read, 0),
                &progress(written, 0),
                Duration::from_secs(secs),
            )
        };
        assert!(render(100, 50, 30).starts_with("75.0% | blocks=2 rows=100/100"));
        assert!(render(100, 50, 30).ends_with("elapsed=30s eta=10s"));
        assert!(render(100, 100, 40).ends_with("elapsed=40s"));
        // A row that is read twice is not done twice.
        assert!(render(300, 100, 40).starts_with("100.0%"));

        let unknown = Work::start(0, 0, none(), none());
        assert_eq!(
            unknown.render(&progress(7, 0), &none(), Duration::ZERO),
            "rows=7 | read=0 B write=0 B | elapsed=0s"
        );
    }
}
