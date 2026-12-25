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

//! Parallel execution planner for sqllogictest suites.
//!
//! Under `--enable_sandbox`, each `.test` file runs in its own random
//! `sandbox_tenant`, yet two classes of state are not tenant-scoped:
//! 1. Unqualified internal stage paths and external stage URLs inside shared
//!    `include` targets (for example a wrapper `.test` file that sets a session
//!    knob and `include`s an existing DDL/DML `.test` file).
//! 2. Process-global cache capacity and `system.caches` counters
//!    (`system$set_cache_capacity`, `system.caches`), which can be perturbed by
//!    concurrent memory-pressure cache reclaims or global capacity overrides.
//!
//! The planner groups selected files that share any stateful source file into a
//! single sequential task (while keeping read-only shared query fragments such
//! as `tpcds`/`tpch` parallel), schedules independent parallel groups in LPT
//! (`total_work_units` descending) order, and runs global-cache groups serially
//! in a trailing exclusive phase.

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::path::Component;
use std::path::Path;
use std::path::PathBuf;

use sqllogictest::ColumnType;
use sqllogictest::Record;

use crate::settings_matrix::SettingsGroup;

const READ_ONLY_KEYWORDS: &[&str] = &[
    "SELECT", "WITH", "VALUES", "SHOW", "EXPLAIN", "DESCRIBE", "DESC", "SET", "UNSET", "USE",
    "ANALYZE",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduledFile {
    pub path: PathBuf,
    pub settings_passes: Vec<SettingsGroup>,
    pub work_units: usize,
    pub stateful_sources: Vec<PathBuf>,
    pub touches_global_cache: bool,
}

impl ScheduledFile {
    pub fn from_records<T: ColumnType>(
        path: PathBuf,
        records: &[Record<T>],
        settings_passes: Vec<SettingsGroup>,
    ) -> Self {
        let work_units = records.len() * (1 + settings_passes.len());
        let mut stateful_sources = BTreeSet::new();
        let mut touches_global_cache = false;

        for record in records {
            let (loc, sql) = match record {
                Record::Statement { loc, sql, .. } | Record::Query { loc, sql, .. } => (loc, sql),
                _ => continue,
            };
            if sql_touches_global_cache(sql) {
                touches_global_cache = true;
            }
            if sql_is_stateful(sql) {
                stateful_sources.insert(normalize_source_path(Path::new(loc.file())));
            }
        }

        Self {
            path,
            settings_passes,
            work_units,
            stateful_sources: stateful_sources.into_iter().collect(),
            touches_global_cache,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduledGroup {
    pub files: Vec<ScheduledFile>,
    pub total_work_units: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionPlan {
    pub parallel_groups: Vec<ScheduledGroup>,
    pub exclusive_groups: Vec<ScheduledGroup>,
}

pub fn build_execution_plan(files: Vec<ScheduledFile>, parallel: usize) -> ExecutionPlan {
    if parallel <= 1 || files.is_empty() {
        let parallel_groups = files
            .into_iter()
            .map(|file| {
                let total_work_units = file.work_units;
                ScheduledGroup {
                    files: vec![file],
                    total_work_units,
                }
            })
            .collect();
        return ExecutionPlan {
            parallel_groups,
            exclusive_groups: Vec::new(),
        };
    }

    let mut dsu = DisjointSet::new(files.len());
    let mut first_owner: HashMap<PathBuf, usize> = HashMap::new();
    for (idx, file) in files.iter().enumerate() {
        for source in &file.stateful_sources {
            if let Some(&prev_idx) = first_owner.get(source) {
                dsu.union(prev_idx, idx);
            } else {
                first_owner.insert(source.clone(), idx);
            }
        }
    }

    let mut root_to_group: HashMap<usize, usize> = HashMap::new();
    let mut groups: Vec<ScheduledGroup> = Vec::new();
    for (idx, file) in files.into_iter().enumerate() {
        let root = dsu.find(idx);
        if let Some(&group_idx) = root_to_group.get(&root) {
            groups[group_idx].total_work_units += file.work_units;
            groups[group_idx].files.push(file);
        } else {
            let group_idx = groups.len();
            root_to_group.insert(root, group_idx);
            let total_work_units = file.work_units;
            groups.push(ScheduledGroup {
                files: vec![file],
                total_work_units,
            });
        }
    }

    let mut parallel_groups = Vec::with_capacity(groups.len());
    let mut exclusive_groups = Vec::new();
    for group in groups {
        if group.files.iter().any(|f| f.touches_global_cache) {
            exclusive_groups.push(group);
        } else {
            parallel_groups.push(group);
        }
    }

    // Start multi-pass / record-heavy groups first (LPT scheduling) so a large group near
    // the end of alphabetical path order (e.g. `type_matrix/keyed_operators.test`) does not
    // straggle alone while all other worker slots sit idle.
    parallel_groups.sort_by(|a, b| {
        b.total_work_units
            .cmp(&a.total_work_units)
            .then_with(|| a.files[0].path.cmp(&b.files[0].path))
    });

    ExecutionPlan {
        parallel_groups,
        exclusive_groups,
    }
}

fn normalize_source_path(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| lexical_normalize(path))
}

fn lexical_normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    out.push(component.as_os_str());
                }
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

fn sql_touches_global_cache(sql: &str) -> bool {
    contains_ignore_ascii_case(sql, "set_cache_capacity")
        || contains_ignore_ascii_case(sql, "system.caches")
}

fn contains_ignore_ascii_case(haystack: &str, needle: &str) -> bool {
    !needle.is_empty()
        && haystack
            .as_bytes()
            .windows(needle.len())
            .any(|window| window.eq_ignore_ascii_case(needle.as_bytes()))
}

fn sql_is_stateful(sql: &str) -> bool {
    let Some(keyword) = first_sql_keyword(sql) else {
        return false;
    };
    !READ_ONLY_KEYWORDS
        .iter()
        .any(|ro| ro.eq_ignore_ascii_case(keyword))
}

fn first_sql_keyword(mut s: &str) -> Option<&str> {
    loop {
        s = s.trim_start();
        if let Some(rest) = s.strip_prefix("--") {
            let pos = rest.find('\n')?;
            s = &rest[pos + 1..];
            continue;
        }
        if let Some(rest) = s.strip_prefix("/*") {
            let pos = rest.find("*/")?;
            s = &rest[pos + 2..];
            continue;
        }
        if let Some(rest) = s.strip_prefix('(') {
            s = rest;
            continue;
        }
        break;
    }

    let len = s
        .bytes()
        .take_while(|b| b.is_ascii_alphabetic() || *b == b'_')
        .count();
    if len == 0 { None } else { Some(&s[..len]) }
}

struct DisjointSet {
    parent: Vec<usize>,
}

impl DisjointSet {
    fn new(size: usize) -> Self {
        Self {
            parent: (0..size).collect(),
        }
    }

    fn find(&mut self, mut x: usize) -> usize {
        while self.parent[x] != x {
            let next = self.parent[x];
            self.parent[x] = self.parent[next];
            x = next;
        }
        x
    }

    fn union(&mut self, a: usize, b: usize) {
        let ra = self.find(a);
        let rb = self.find(b);
        if ra != rb {
            // Anchor to the lower index so group order stays deterministic.
            if ra < rb {
                self.parent[rb] = ra;
            } else {
                self.parent[ra] = rb;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use sqllogictest::parse_file;
    use tempfile::tempdir;

    use super::*;
    use crate::util::ColumnType as TestColumnType;

    fn file(
        name: &str,
        work_units: usize,
        stateful_sources: &[&str],
        touches_global_cache: bool,
    ) -> ScheduledFile {
        ScheduledFile {
            path: PathBuf::from(name),
            settings_passes: vec![],
            work_units,
            stateful_sources: stateful_sources
                .iter()
                .map(|p| lexical_normalize(Path::new(p)))
                .collect(),
            touches_global_cache,
        }
    }

    #[test]
    fn serial_execution_preserves_original_file_order() {
        let files = vec![
            file("a_small.test", 10, &["a_small.test"], false),
            file("c_cache.test", 50, &["c_cache.test"], true),
            file("z_heavy.test", 900, &["a_small.test"], false),
        ];
        let plan = build_execution_plan(files, 1);
        assert!(plan.exclusive_groups.is_empty());
        let paths: Vec<&Path> = plan
            .parallel_groups
            .iter()
            .flat_map(|g| g.files.iter().map(|f| f.path.as_path()))
            .collect();
        assert_eq!(paths, vec![
            Path::new("a_small.test"),
            Path::new("c_cache.test"),
            Path::new("z_heavy.test"),
        ]);
    }

    #[test]
    fn parallel_execution_schedules_heaviest_groups_first() {
        let files = vec![
            file("a_small.test", 10, &["a_small.test"], false),
            file("z_heavy.test", 900, &["z_heavy.test"], false),
            file("m_medium.test", 100, &["m_medium.test"], false),
            file("b_medium.test", 100, &["b_medium.test"], false),
        ];
        let plan = build_execution_plan(files, 8);
        assert!(plan.exclusive_groups.is_empty());
        let paths: Vec<Vec<&Path>> = plan
            .parallel_groups
            .iter()
            .map(|g| g.files.iter().map(|f| f.path.as_path()).collect())
            .collect();
        assert_eq!(paths, vec![
            vec![Path::new("z_heavy.test")],
            vec![Path::new("b_medium.test")],
            vec![Path::new("m_medium.test")],
            vec![Path::new("a_small.test")],
        ]);
    }

    #[test]
    fn groups_files_sharing_stateful_included_source() {
        let temp = tempdir().unwrap();
        let base_dir = temp.path().join("suites/base");
        let cluster_dir = temp.path().join("suites/mode/cluster");
        std::fs::create_dir_all(&base_dir).unwrap();
        std::fs::create_dir_all(&cluster_dir).unwrap();

        let shared = base_dir.join("09_0026_merge_into.test");
        std::fs::write(
            &shared,
            "statement ok\ncreate stage s6_merge_into;\n\nquery I\nselect 1;\n----\n1\n",
        )
        .unwrap();

        let wrapper = base_dir.join("09_0072_wrapper.test");
        std::fs::write(
            &wrapper,
            "statement ok\nset enable_mutation_in_place_update = 1;\n\ninclude ./09_0026_merge_into.test\n",
        )
        .unwrap();

        let cluster_wrapper = cluster_dir.join("merge_wrapper.test");
        std::fs::write(
            &cluster_wrapper,
            "include ../../base/09_0026_merge_into.test\n",
        )
        .unwrap();

        let independent = base_dir.join("10_independent.test");
        std::fs::write(&independent, "query I\nselect 42;\n----\n42\n").unwrap();

        let mut scheduled = Vec::new();
        for path in [&shared, &independent, &wrapper, &cluster_wrapper] {
            let records = parse_file::<TestColumnType>(path).unwrap();
            scheduled.push(ScheduledFile::from_records(path.clone(), &records, vec![]));
        }

        let plan = build_execution_plan(scheduled, 8);
        assert!(plan.exclusive_groups.is_empty());
        assert_eq!(plan.parallel_groups.len(), 2);
        let first_group_paths: Vec<&Path> = plan.parallel_groups[0]
            .files
            .iter()
            .map(|f| f.path.as_path())
            .collect();
        assert_eq!(first_group_paths, vec![
            shared.as_path(),
            wrapper.as_path(),
            cluster_wrapper.as_path(),
        ]);
        assert_eq!(plan.parallel_groups[1].files[0].path, independent);
    }

    #[test]
    fn read_only_shared_includes_stay_parallel() {
        let temp = tempdir().unwrap();
        let tpcds_dir = temp.path().join("tpcds");
        std::fs::create_dir_all(&tpcds_dir).unwrap();

        let q1 = tpcds_dir.join("Q1");
        std::fs::write(
            &q1,
            "# TPC-DS Q1\nquery I\n-- SQL comment\nwith cte as (select 1 as x) select x from cte;\n----\n1\n",
        )
        .unwrap();

        let queries = tpcds_dir.join("queries.test");
        std::fs::write(
            &queries,
            "statement ok\nset sandbox_tenant = 'test_tenant';\n\nstatement ok\nuse tpcds;\n\nstatement ok\nanalyze table item;\n\ninclude ./Q1\n",
        )
        .unwrap();

        let spill = tpcds_dir.join("tpcds_spill_1.test");
        std::fs::write(
            &spill,
            "statement ok\nset query_out_of_memory_behavior = 'spilling';\n\ninclude Q1\n",
        )
        .unwrap();

        let mut scheduled = Vec::new();
        for path in [&queries, &spill] {
            let records = parse_file::<TestColumnType>(path).unwrap();
            scheduled.push(ScheduledFile::from_records(path.clone(), &records, vec![]));
        }

        let plan = build_execution_plan(scheduled, 4);
        assert_eq!(plan.parallel_groups.len(), 2);
        assert!(plan.exclusive_groups.is_empty());
    }

    #[test]
    fn isolates_global_cache_files_into_exclusive_phase() {
        let temp = tempdir().unwrap();
        let cache_test = temp.path().join("09_0043_set_cache_cap.test");
        std::fs::write(
            &cache_test,
            "statement ok\ncall system$set_cache_capacity('memory_cache_segment_block_metas', 3);\n\nquery B\nselect sum(hit) > 0 from system.caches;\n----\n1\n",
        )
        .unwrap();
        let normal_test = temp.path().join("03_0038_spill.test");
        std::fs::write(&normal_test, "statement ok\ncreate table t as select 1;\n").unwrap();

        let cache_records = parse_file::<TestColumnType>(&cache_test).unwrap();
        let normal_records = parse_file::<TestColumnType>(&normal_test).unwrap();
        let plan = build_execution_plan(
            vec![
                ScheduledFile::from_records(cache_test.clone(), &cache_records, vec![]),
                ScheduledFile::from_records(normal_test.clone(), &normal_records, vec![]),
            ],
            8,
        );

        assert_eq!(plan.parallel_groups.len(), 1);
        assert_eq!(plan.parallel_groups[0].files[0].path, normal_test);
        assert_eq!(plan.exclusive_groups.len(), 1);
        assert_eq!(plan.exclusive_groups[0].files[0].path, cache_test);
    }

    #[test]
    fn real_suites_group_merge_includes_and_keep_tpcds_tpch_parallel() {
        let suites_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("suites");

        let fuse_files = [
            suites_root.join("base/09_fuse_engine/09_0026_merge_into.test"),
            suites_root.join("base/09_fuse_engine/09_0043_set_cache_cap.test"),
            suites_root.join("base/09_fuse_engine/09_0064_segment_zone_map.test"),
            suites_root
                .join("base/09_fuse_engine/09_0072_merge_into_in_place_update_existing.test"),
        ];
        let fuse_scheduled: Vec<_> = fuse_files
            .iter()
            .map(|p| {
                let records = parse_file::<TestColumnType>(p).unwrap();
                ScheduledFile::from_records(p.clone(), &records, vec![])
            })
            .collect();
        let fuse_plan = build_execution_plan(fuse_scheduled, 8);
        assert_eq!(fuse_plan.parallel_groups.len(), 1);
        assert_eq!(fuse_plan.parallel_groups[0].files.len(), 2);
        assert_eq!(fuse_plan.exclusive_groups.len(), 2);

        for ro_suite in ["tpcds", "tpch"] {
            let mut ro_paths: Vec<PathBuf> = std::fs::read_dir(suites_root.join(ro_suite))
                .unwrap()
                .filter_map(|e| {
                    let p = e.ok()?.path();
                    (p.extension().and_then(|s| s.to_str()) == Some("test")).then_some(p)
                })
                .collect();
            ro_paths.sort();
            let count = ro_paths.len();
            let scheduled: Vec<_> = ro_paths
                .into_iter()
                .map(|p| {
                    let records = parse_file::<TestColumnType>(&p).unwrap();
                    ScheduledFile::from_records(p, &records, vec![])
                })
                .collect();
            let plan = build_execution_plan(scheduled, 8);
            assert!(plan.exclusive_groups.is_empty(), "{ro_suite}");
            assert_eq!(plan.parallel_groups.len(), count, "{ro_suite}");
        }
    }
}
