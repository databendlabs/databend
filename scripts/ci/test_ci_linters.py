#!/usr/bin/env python3
# Copyright 2021 Datafuse Labs
# SPDX-License-Identifier: Apache-2.0
#
# Unit tests for repository lint enforcers in scripts/ci/.

from __future__ import annotations

import importlib.util
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent


def load_script(filename: str, module_name: str):
    spec = importlib.util.spec_from_file_location(module_name, SCRIPTS_DIR / filename)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


TEST_LAYOUT = load_script("ci-check-test-module-layout.py", "ci_check_test_module_layout")
COL_ID = load_script("ci-check-column-id-casts.py", "ci_check_column_id_casts")
STATELESS = load_script("ci-check-stateless-naming.py", "ci_check_stateless_naming")
DOC_LINKS = load_script("ci-check-doc-links.py", "ci_check_doc_links")
OPT_RULES = load_script(
    "ci-check-optimizer-rule-patterns.py", "ci_check_optimizer_rule_patterns"
)
RUNTIME_USAGE = load_script("ci-check-runtime-usage.py", "ci_check_runtime_usage")


class TestModuleLayoutTests(unittest.TestCase):
    def test_valid_trailing_mod_tests(self):
        src = """
pub fn add(a: i32, b: i32) -> i32 {
    let brace_in_str = "{ not a brace }";
    let raw = r#"{"a": 1}"#;
    let ch = '}';
    let _ = (brace_in_str, raw, ch);
    a + b
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn works() {
        assert_eq!(add(1, 2), 3);
    }
}
"""
        self.assertEqual(TEST_LAYOUT.check_rust_source(src), [])

    def test_interleaved_mod_tests_fails(self):
        src = """
pub fn a() {}

#[cfg(test)]
mod tests {
    #[test]
    fn t() {}
}

pub fn b() {}
"""
        issues = TEST_LAYOUT.check_rust_source(src)
        self.assertTrue(any("not at the end" in i for i in issues))

    def test_wrong_mod_name_fails(self):
        src = """
pub fn a() {}

#[cfg(test)]
mod foo_tests {
    #[test]
    fn t() {}
}
"""
        issues = TEST_LAYOUT.check_rust_source(src)
        self.assertTrue(any("must be named `tests`" in i for i in issues))

    def test_multiple_cfg_test_mods_fails(self):
        src = """
#[cfg(test)]
mod tests {
    #[test]
    fn t1() {}
}

#[cfg(test)]
mod tests {
    #[test]
    fn t2() {}
}
"""
        issues = TEST_LAYOUT.check_rust_source(src)
        self.assertTrue(any("multiple inline" in i for i in issues))

    def test_top_level_test_fn_fails(self):
        src = """
#[test]
fn stray() {}
"""
        issues = TEST_LAYOUT.check_rust_source(src)
        self.assertTrue(any("top-level #[test]" in i for i in issues))

    def test_external_cfg_test_mod_decl_is_allowed(self):
        src = """
#[cfg(test)]
mod test_helpers;

pub fn a() {}
"""
        self.assertEqual(TEST_LAYOUT.check_rust_source(src), [])


class ColumnIdCastTests(unittest.TestCase):
    def test_detects_as_column_id_ignores_comments(self):
        src = """
// idx as ColumnId in a comment is ignored
let a = field.column_id();
let b = idx as ColumnId;
"""
        self.assertEqual(COL_ID.find_as_column_id_casts(src), [4])

    def test_clean_source_passes(self):
        src = "let id: ColumnId = field.column_id();\n"
        self.assertEqual(COL_ID.find_as_column_id_casts(src), [])


class StatelessNamingTests(unittest.TestCase):
    def test_valid_and_invalid_entries(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cat = root / "05_hints"
            cat.mkdir()
            (cat / "05_0001_good.sql").write_text("SELECT 1;\n")
            (cat / "05_0001_good.result").write_text("1\n")
            (cat / "bad_name.sql").write_text("SELECT 1;\n")
            (root / "bad_dir").mkdir()

            violations, _ = STATELESS.check_stateless_dir(root)
            self.assertTrue(any("bad_name.sql" in v for v in violations))
            self.assertTrue(any("bad_dir" in v for v in violations))
            self.assertFalse(any("05_0001_good" in v for v in violations))


class DocLinksTests(unittest.TestCase):
    def test_catches_broken_links_and_backtick_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "src").mkdir()
            (root / "src" / "real.rs").write_text("")
            (root / "AGENTS.md").write_text(
                "See [missing](docs/nope.md) and `src/real.rs` and `src/ghost.rs` and `tests/it/`.\n"
            )
            (root / "LICENSING.md").write_text("```\nsrc/real.rs\nsrc/missing_ee.rs\n```\n")

            link_problems = DOC_LINKS.check_relative_links(root, "AGENTS.md")
            self.assertEqual(len(link_problems), 1)
            self.assertIn("docs/nope.md", link_problems[0])

            bt_problems = DOC_LINKS.check_backticked_repo_paths(root, "AGENTS.md")
            self.assertEqual(len(bt_problems), 1)
            self.assertIn("src/ghost.rs", bt_problems[0])

            lic_problems = DOC_LINKS.check_licensing_paths(root)
            self.assertEqual(len(lic_problems), 1)
            self.assertIn("src/missing_ee.rs", lic_problems[0])


class OptimizerRulePatternTests(unittest.TestCase):
    def test_detects_noop_self_transform(self):
        src = """
// state.add_result(s_expr.clone()); in comment ignored
if filter.depends_on_other_rows() {
    state.add_result(s_expr.clone());
    return Ok(());
}
"""
        self.assertEqual(OPT_RULES.find_self_transforms(src), [4])

    def test_early_return_ok_passes(self):
        src = "if filter.depends_on_other_rows() { return Ok(()); }\n"
        self.assertEqual(OPT_RULES.find_self_transforms(src), [])


class RuntimeUsageTests(unittest.TestCase):
    def test_detects_spawn_blocking_outside_tests(self):
        src = """
fn work() {
    // spawn_blocking(|| {}) ignored in comment
    databend_common_base::runtime::spawn_blocking(|| 1);
    let _ = try_spawn_blocking(|| 2);
}

#[cfg(test)]
mod tests {
    fn t() {
        spawn_blocking(|| 3);
    }
}
"""
        self.assertEqual(RUNTIME_USAGE.find_spawn_blocking_calls(src), [4, 5])

    def test_detects_cpu_decode_directly_inside_io_spawn(self):
        src = """
async fn bad() {
    GlobalIORuntime::instance().spawn(async move {
        reader.deserialize_files(1, &files, chunks, &fmt)
    }).await;
}

async fn bad_bound() {
    let runtime = GlobalIORuntime::instance();
    runtime.spawn(async move {
        let blocks = segment.block_metas()?;
        let _ = block_reader.read_by_meta(&settings, &meta, &fmt).await?;
        Ok(())
    }).await;
}
"""
        hits = RUNTIME_USAGE.find_cpu_work_in_io_spawns(src)
        self.assertEqual(len(hits), 3)
        self.assertTrue(any("deserialize_files" in call for _, call in hits))
        self.assertTrue(any("block_metas" in call for _, call in hits))
        self.assertTrue(any("read_by_meta" in call for _, call in hits))

    def test_allows_offloaded_run_cpu_inside_io_spawn(self):
        src = """
async fn good() {
    let runtime = GlobalIORuntime::instance();
    runtime.spawn(async move {
        let raw = reader.read_files_by_merge_io(&settings, &files, &None).await?;
        let block = run_cpu(move || {
            let _ = segment.block_metas()?;
            reader.deserialize_files(1, &files, raw.columns_chunks()?, &fmt)
        }).await?;
        Ok(block)
    }).await;
}
"""
        self.assertEqual(RUNTIME_USAGE.find_cpu_work_in_io_spawns(src), [])


if __name__ == "__main__":
    unittest.main()
