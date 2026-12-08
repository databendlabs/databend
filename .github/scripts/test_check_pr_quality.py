#!/usr/bin/env python3

import importlib.util
import sys
import unittest
from pathlib import Path

MODULE_PATH = Path(__file__).with_name("check_pr_quality.py")
SPEC = importlib.util.spec_from_file_location("check_pr_quality", MODULE_PATH)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
sys.modules[SPEC.name] = MODULE
SPEC.loader.exec_module(MODULE)

GOOD_BODY = """I hereby agree to the terms of the CLA available at: https://docs.databend.com/dev/policies/cla/

## Summary

`INSERT OVERWRITE` leaves orphan snapshots when the transaction aborts
midway, because the purge step runs before commit. Move the purge after
commit and add a regression test.

- fixes: #12345

## Tests

- [x] Logic Test

## Type of change

- [x] Bug Fix (non-breaking change which fixes an issue)
"""


def filled_summary(body):
    return body.replace("<<SUMMARY>>", "")


class ValidateBodyTests(unittest.TestCase):
    def test_good_body_passes(self):
        self.assertEqual(MODULE.validate_body(GOOD_BODY), [])

    def test_empty_body_fails(self):
        problems = MODULE.validate_body("<!-- template only -->\n\n")
        self.assertTrue(any("empty" in p for p in problems))

    def test_template_only_summary_fails(self):
        body = GOOD_BODY.replace(
            "`INSERT OVERWRITE` leaves orphan snapshots when the transaction aborts\n"
            "midway, because the purge step runs before commit. Move the purge after\n"
            "commit and add a regression test.\n\n- fixes: #12345",
            "<!-- Briefly describe what this PR aims to solve. -->",
        )
        problems = MODULE.validate_body(body)
        self.assertTrue(any("## Summary" in p for p in problems))
        self.assertEqual(len(problems), 1)

    def test_oversized_body_fails(self):
        body = GOOD_BODY + "\nfiller " * 2000
        problems = MODULE.validate_body(body)
        self.assertTrue(any("characters" in p for p in problems))

    def test_pasted_dump_fails(self):
        body = GOOD_BODY + "\n```\n" + "log line\n" * 200 + "```\n"
        problems = MODULE.validate_body(body)
        self.assertTrue(any("pasted blocks" in p for p in problems))

    def test_minified_line_fails(self):
        body = GOOD_BODY + "\n" + "x" * 2500 + "\n"
        problems = MODULE.validate_body(body)
        self.assertTrue(any("single line" in p for p in problems))

    def test_repetition_fails(self):
        body = GOOD_BODY + ("\nThis change holistically improves the system overall.")
        body = GOOD_BODY + ("\nThis change holistically improves the system overall." * 1)
        repeated = "\nThis change holistically improves the whole system overall."
        body = GOOD_BODY + repeated * 5
        problems = MODULE.validate_body(body)
        self.assertTrue(any("appears" in p for p in problems))

    def test_short_repetition_is_ignored(self):
        body = GOOD_BODY + "\n- [x] ok" * 10
        self.assertEqual(MODULE.validate_body(body), [])

    def test_extra_h2_section_fails(self):
        body = GOOD_BODY + "\n## Implementation\n\nDetails.\n"
        problems = MODULE.validate_body(body)
        self.assertTrue(any("unexpected top-level PR sections" in p for p in problems))

    def test_checkbox_section_extra_prose_fails(self):
        body = GOOD_BODY + "\nRan cargo test locally.\n"
        problems = MODULE.validate_body(body)
        self.assertTrue(any("must contain only template checkboxes" in p for p in problems))

    def test_harden_review_missing_skill_link_fails(self):
        body = GOOD_BODY + "\n## Harden Review\n\n- [x] Passed\n- Models: None\n"
        problems = MODULE.validate_body(body)
        self.assertTrue(any("Harden skill link" in p for p in problems))

    def test_harden_review_with_skill_link_passes(self):
        body = (
            GOOD_BODY
            + "\n## Harden Review\n\n"
            + "Before merge, review using the [Harden skill](https://github.com/evotai/evot-skills/blob/main/skills/harden/SKILL.md).\n\n"
            + "- [x] Passed\n- Models: None\n"
        )
        self.assertEqual(MODULE.validate_body(body), [])

    def test_reviewable_footer_after_checkbox_section_passes(self):
        body = (
            GOOD_BODY
            + "\n<!-- Reviewable:start -->\n---\nThis change is on Reviewable\n<!-- Reviewable:end -->\n"
        )
        self.assertEqual(MODULE.validate_body(body), [])


BENCH_BODY = GOOD_BODY.replace(
    "- [x] Logic Test", "- [x] Logic Test\n- [x] Benchmark Test"
)


class BenchmarkStorageTests(unittest.TestCase):
    def test_local_fs_benchmark_fails(self):
        body = BENCH_BODY.replace(
            "- fixes: #12345",
            "Measured on a 16-core host (local FS, 3 runs): 1.8x faster.\n\n- fixes: #12345",
        )
        problems = MODULE.validate_body(body)
        self.assertTrue(any("local FS" in p for p in problems))

    def test_fs_type_config_fails(self):
        body = BENCH_BODY.replace(
            "- fixes: #12345",
            'Ran with `type = "fs"` storage: 2x faster.\n\n- fixes: #12345',
        )
        problems = MODULE.validate_body(body)
        self.assertTrue(any("local FS" in p for p in problems))

    def test_benchmark_without_storage_passes(self):
        # Micro-benchmarks (kernels, meta RPC) do not touch table storage.
        self.assertEqual(MODULE.validate_body(BENCH_BODY), [])

    def test_s3_benchmark_passes(self):
        body = BENCH_BODY.replace(
            "- fixes: #12345",
            "Measured on S3 storage (MinIO), 3 runs: 1.8x faster.\n\n- fixes: #12345",
        )
        self.assertEqual(MODULE.validate_body(body), [])

    def test_local_fs_without_benchmark_is_ignored(self):
        body = GOOD_BODY.replace(
            "- fixes: #12345", "Fix a local FS path bug.\n\n- fixes: #12345"
        )
        self.assertEqual(MODULE.validate_body(body), [])

    def test_template_comment_does_not_count(self):
        body = BENCH_BODY.replace(
            "- fixes: #12345",
            "<!-- local FS results are rejected -->Measured on S3, 3 runs.\n\n- fixes: #12345",
        )
        self.assertEqual(MODULE.validate_body(body), [])


class SummaryTextTests(unittest.TestCase):
    def test_extracts_summary_without_comments(self):
        text = MODULE.summary_text(GOOD_BODY)
        self.assertIn("INSERT OVERWRITE", text)
        self.assertNotIn("## Tests", text)

    def test_missing_summary_is_empty(self):
        self.assertEqual(MODULE.summary_text("no headings here"), "")


if __name__ == "__main__":
    unittest.main()
