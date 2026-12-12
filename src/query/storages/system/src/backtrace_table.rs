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

use std::any::type_name;
use std::fmt::Write;
use std::sync::Arc;

use databend_common_base::get_all_tasks;
use databend_common_base::runtime::Runtime;
use databend_common_catalog::table::DistributionLevel;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchemaRefExt;
use databend_common_expression::types::StringType;
use databend_common_meta_app::schema::TableIdent;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::TableMeta;
use regex::Captures;

use crate::SyncOneBlockSystemTable;
use crate::SyncSystemTable;

pub struct BacktraceTable {
    table_info: TableInfo,
}

#[async_trait::async_trait]
impl SyncSystemTable for BacktraceTable {
    const NAME: &'static str = "system.backtrace";

    // Allow distributed query.
    const DISTRIBUTION_LEVEL: DistributionLevel = DistributionLevel::Warehouse;

    fn get_table_info(&self) -> &TableInfo {
        &self.table_info
    }

    fn get_full_data(&self, ctx: Arc<dyn TableContext>) -> Result<DataBlock> {
        let local_node = ctx.get_cluster().local_id.clone();
        let (tasks, polling_tasks) = get_all_tasks(false);
        let tasks_size = tasks.len() + polling_tasks.len();

        let mut nodes: Vec<String> = Vec::with_capacity(tasks_size);
        let mut queries_id: Vec<String> = Vec::with_capacity(tasks_size);
        let mut queries_status: Vec<String> = Vec::with_capacity(tasks_size);
        let mut stacks: Vec<String> = Vec::with_capacity(tasks_size);
        let regex = regex::Regex::new("<(.+) as .+>").unwrap();

        for (status, mut tasks) in [
            ("PENDING".to_string(), tasks),
            ("RUNNING".to_string(), polling_tasks),
        ] {
            tasks.sort_by(|l, r| Ord::cmp(&l.stack_frames.len(), &r.stack_frames.len()));

            for item in tasks.into_iter().rev() {
                let mut stack_frames = String::new();
                let mut frames_iter = item.stack_frames.into_iter();
                let query_id = match frames_iter.next() {
                    Some(frame) => {
                        let (query_id, formatted) = parse_root_frame(frame);
                        writeln!(stack_frames, "{}", formatted).unwrap();
                        query_id
                    }
                    None => String::from("Global"),
                };

                for mut frame in frames_iter {
                    frame = frame.replace("::{{closure}}", "");
                    let frame = regex
                        .replace(&frame, |caps: &Captures| caps[1].to_string())
                        .to_string();
                    writeln!(stack_frames, "{}", frame).unwrap();
                }

                nodes.push(local_node.clone());
                stacks.push(stack_frames);
                queries_id.push(query_id);
                queries_status.push(status.clone());
            }
        }

        Ok(DataBlock::new_from_columns(vec![
            StringType::from_data(nodes),
            StringType::from_data(queries_id),
            StringType::from_data(queries_status),
            StringType::from_data(stacks),
        ]))
    }
}

impl BacktraceTable {
    pub fn create(table_id: u64) -> Arc<dyn Table> {
        let schema = TableSchemaRefExt::create(vec![
            TableField::new("node", TableDataType::String),
            TableField::new("query_id", TableDataType::String),
            TableField::new("status", TableDataType::String),
            TableField::new("stack", TableDataType::String),
        ]);

        let table_info = TableInfo {
            desc: "'system'.'backtrace'".to_string(),
            name: "backtrace".to_string(),
            ident: TableIdent::new(table_id, 0),
            meta: TableMeta {
                schema,
                engine: "SystemBacktrace".to_string(),

                ..Default::default()
            },
            ..Default::default()
        };

        SyncOneBlockSystemTable::create(BacktraceTable { table_info })
    }
}

fn parse_root_frame(mut frame: String) -> (String, String) {
    const QUERY_PREFIX: &str = "Running query ";
    const GLOBAL_TASK: &str = "Global spawn task";

    if let Some(start) = frame.find(QUERY_PREFIX) {
        let rest = &frame[start + QUERY_PREFIX.len()..];
        let (task_name, tail) = match rest.rfind(" at ") {
            Some(at_pos) => (&rest[..at_pos], &rest[at_pos..]),
            None => (rest, ""),
        };
        for (task_suffix, kind) in [(" spawn task", "spawn"), (" IO task", "io")] {
            if let Some(query_id) = task_name.strip_suffix(task_suffix) {
                let formatted = format!(
                    "{}{}::{}{}",
                    &frame[..start],
                    type_name::<Runtime>(),
                    kind,
                    tail
                );
                return (query_id.to_string(), formatted);
            }
        }
    } else if frame.contains(GLOBAL_TASK) {
        let replaced = format!("{}::spawn", type_name::<Runtime>());
        frame = frame.replace(GLOBAL_TASK, &replaced);
    }

    (String::from("Global"), frame)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_root_frame() {
        let rt = type_name::<Runtime>();

        let (qid, frame) = parse_root_frame(
            "╼ [query-worker id=7] Running query 01a25f12e01f7443947a3493c2867344 spawn task at src/http_query.rs:923:50".to_string(),
        );
        assert_eq!(qid, "01a25f12e01f7443947a3493c2867344");
        assert_eq!(
            frame,
            format!("╼ [query-worker id=7] {rt}::spawn at src/http_query.rs:923:50")
        );

        let (qid, frame) = parse_root_frame(
            "╼ [IO-worker id=5] Running query 01a25f12e01f7443947a3493c2867344 IO task at src/runtime_layer.rs:397:14".to_string(),
        );
        assert_eq!(qid, "01a25f12e01f7443947a3493c2867344");
        assert_eq!(
            frame,
            format!("╼ [IO-worker id=5] {rt}::io at src/runtime_layer.rs:397:14")
        );

        let (qid, frame) = parse_root_frame(
            "╼ [query-worker id=7] Global spawn task at src/main.rs:10:1".to_string(),
        );
        assert_eq!(qid, "Global");
        assert_eq!(
            frame,
            format!("╼ [query-worker id=7] {rt}::spawn at src/main.rs:10:1")
        );

        let (qid, frame) =
            parse_root_frame("╼ Running query legacy123 spawn task at src/lib.rs:1:1".to_string());
        assert_eq!(qid, "legacy123");
        assert_eq!(frame, format!("╼ {rt}::spawn at src/lib.rs:1:1"));

        let (qid, frame) = parse_root_frame(
            "╼ [IO-worker id=5] Running query nightly spawn task 42 IO task at src/runtime_layer.rs:397:14 [POLLING]".to_string(),
        );
        assert_eq!(qid, "nightly spawn task 42");
        assert_eq!(
            frame,
            format!("╼ [IO-worker id=5] {rt}::io at src/runtime_layer.rs:397:14 [POLLING]")
        );

        let (qid, frame) = parse_root_frame(
            "╼ [query-worker id=7] Running query nightly IO task 42 spawn task at src/http_query.rs:923:50".to_string(),
        );
        assert_eq!(qid, "nightly IO task 42");
        assert_eq!(
            frame,
            format!("╼ [query-worker id=7] {rt}::spawn at src/http_query.rs:923:50")
        );

        let raw = "╼ [batch-vacuum-drop-tables-worker id=9] Runtime::try_spawn_batch task at src/runtime.rs:238:1".to_string();
        let (qid, frame) = parse_root_frame(raw.clone());
        assert_eq!(qid, "Global");
        assert_eq!(frame, raw);
    }
}
