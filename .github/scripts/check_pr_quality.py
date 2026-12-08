#!/usr/bin/env python3
"""Check PR description writing quality (PR Assistant `quality` job).

Enforces the description bar from AI_POLICY.md on the PR body: the author
must describe the concrete problem in their own words, concisely. Bloated
descriptions, pasted log/stack dumps, repeated boilerplate, and a Summary
section left at its template placeholder are rejected. When `Benchmark Test`
is checked, results must come from S3 storage (real S3 or MinIO), not local FS.

Scope note: the `## AI assistance` section is validated by the separate
`ai_assistance` job (check_pr_ai_assistance.py); this script intentionally
does not duplicate it.

Reads the pull_request payload from GITHUB_EVENT_PATH and reports
through GITHUB_OUTPUT (`quality` = valid/invalid, `problems` = bullet list).
Exits non-zero when the description is below the bar. Stdlib only.
"""

import json
import os
import re
import sys
import uuid

MAX_BODY_CHARS = 8000
MIN_SUMMARY_CHARS = 30
MAX_CODE_BLOCK_LINES = 60
MAX_TOTAL_CODE_LINES = 120
MAX_LINE_CHARS = 2000
MIN_REPEAT_LINE_CHARS = 40
MAX_LINE_REPEATS = 4

ALLOWED_H2_SECTIONS = frozenset(
    {
        "summary",
        "tests",
        "type of change",
        "compatibility",
        "harden review",
        "ai assistance",
    }
)
CHECKBOX_ONLY_SECTIONS = frozenset({"tests", "type of change", "compatibility"})
HARDEN_SKILL_URL = "https://github.com/evotai/evot-skills/blob/main/skills/harden/SKILL.md"
BENCHMARK_CHECKED_RE = re.compile(r"(?im)^\s*-\s+\[[xX]\]\s+Benchmark Test\b")
LOCAL_FS_RE = re.compile(
    r"(?i)\blocal[\s_-]?(?:fs|file[\s_-]?system)\b|\btype\s*=\s*[\"']fs[\"']"
)


def strip_html_comments(text):
    return re.sub(r"<!--.*?-->", "", text, flags=re.DOTALL)


def code_block_stats(text):
    """Return (longest fenced block in lines, total fenced lines)."""
    longest = 0
    total = 0
    current = 0
    in_block = False
    for line in text.splitlines():
        if line.strip().startswith("```"):
            if in_block:
                longest = max(longest, current)
                total += current
                current = 0
                in_block = False
            else:
                in_block = True
            continue
        if in_block:
            current += 1
    if in_block:  # unterminated fence still counts as a dump
        longest = max(longest, current)
        total += current
    return longest, total


def repeated_lines(text):
    counts = {}
    for raw in text.splitlines():
        line = raw.strip()
        if len(line) < MIN_REPEAT_LINE_CHARS:
            continue
        counts[line] = counts.get(line, 0) + 1
    return [line for line, n in counts.items() if n >= MAX_LINE_REPEATS]


def summary_text(body):
    """Content of the '## Summary' section with template comments removed."""
    match = re.search(r"(?ms)^##\s+Summary\s*\n(.*?)(?=^##\s|\Z)", body)
    if not match:
        return ""
    return strip_html_comments(match.group(1)).strip()


def extract_h2_sections(body):
    """Return ordered list of (heading_text, section_content) outside fenced code blocks."""
    cleaned = re.sub(
        r"<!--\s*Reviewable:start\s*-->.*?<!--\s*Reviewable:end\s*-->",
        "",
        body,
        flags=re.DOTALL,
    )
    sections = []
    current_heading = None
    current_lines = []
    in_fence = False
    for line in strip_html_comments(cleaned).splitlines():
        if line.strip().startswith("```"):
            in_fence = not in_fence
            if current_heading is not None:
                current_lines.append(line)
            continue
        if not in_fence:
            m = re.match(r"^##\s+(.+?)\s*$", line)
            if m:
                if current_heading is not None:
                    sections.append((current_heading, "\n".join(current_lines)))
                current_heading = m.group(1)
                current_lines = []
                continue
        if current_heading is not None:
            current_lines.append(line)
    if current_heading is not None:
        sections.append((current_heading, "\n".join(current_lines)))
    return sections


def validate_template_structure(body):
    """Check allowed H2 headings, checkbox-only sections, and Harden Review link."""
    problems = []
    sections = extract_h2_sections(body)
    extra_headings = [
        heading
        for heading, _ in sections
        if heading.casefold() not in ALLOWED_H2_SECTIONS
    ]
    if extra_headings:
        formatted = ", ".join(f"`## {h}`" for h in extra_headings)
        problems.append(
            f"unexpected top-level PR sections ({formatted}) - keep changes, "
            "motivation, and details inside `## Summary` instead of adding new `##` sections"
        )

    for heading, content in sections:
        key = heading.casefold()
        if key in CHECKBOX_ONLY_SECTIONS:
            non_checkbox = [
                line.strip()
                for line in content.splitlines()
                if line.strip()
                and not re.match(r"^-\s+\[[ xX]\]\s+", line.strip())
            ]
            if non_checkbox:
                problems.append(
                    f"`## {heading}` must contain only template checkboxes "
                    f"(found extra line: \"{non_checkbox[0][:60]}\") - describe details in `## Summary`"
                )
        elif key == "harden review":
            if HARDEN_SKILL_URL not in content:
                problems.append(
                    f"`## {heading}` must keep the visible Harden skill link ({HARDEN_SKILL_URL})"
                )
    return problems


def validate_benchmark_storage(body):
    """Benchmark results must come from S3 storage (real S3 or MinIO), not local FS."""
    if not BENCHMARK_CHECKED_RE.search(body):
        return []
    plain = strip_html_comments(body)
    if LOCAL_FS_RE.search(plain):
        return [
            "benchmark results mention local FS storage - local FS hides "
            "object-storage latency; rerun on S3 (real S3 or MinIO) and "
            "state the backend in `## Summary`"
        ]
    return []


def validate_body(body):
    """Return a list of human-readable problems (empty when the body is fine)."""
    problems = []
    plain = strip_html_comments(body).strip()
    if not plain:
        problems.append(
            "the description is empty or contains only template comments - "
            "state the problem in your own words"
        )
        return problems

    if len(summary_text(body)) < MIN_SUMMARY_CHARS:
        problems.append(
            "the `## Summary` section has no real content - state the root "
            "cause or user-visible problem and why this fix is correct, in "
            "at least a sentence or two"
        )
    if len(body) > MAX_BODY_CHARS:
        problems.append(
            "the description is %d characters (limit %d) - long generated "
            "essays are not reviewable; keep only what a human needs to "
            "understand the change" % (len(body), MAX_BODY_CHARS)
        )
    longest, total = code_block_stats(body)
    if longest > MAX_CODE_BLOCK_LINES or total > MAX_TOTAL_CODE_LINES:
        problems.append(
            "large pasted blocks detected (longest %d lines, total %d lines; "
            "limits %d/%d) - move logs and stack traces to a gist or a "
            "<details> block and keep the description itself short"
            % (longest, total, MAX_CODE_BLOCK_LINES, MAX_TOTAL_CODE_LINES)
        )
    if any(len(line) > MAX_LINE_CHARS for line in body.splitlines()):
        problems.append(
            "a single line longer than %d characters was found - this looks "
            "like a pasted dump; attach it as a file instead" % MAX_LINE_CHARS
        )
    dups = repeated_lines(body)
    if dups:
        problems.append(
            "the same sentence appears %d+ times (e.g. \"%s...\") - repeated "
            "boilerplate is a sign of unfiltered generated output"
            % (MAX_LINE_REPEATS, dups[0][:60])
        )
    problems.extend(validate_template_structure(body))
    problems.extend(validate_benchmark_storage(body))
    return problems


def write_output(name, value):
    output_path = os.environ.get("GITHUB_OUTPUT")
    if not output_path:
        return
    delimiter = "ghadelimiter_%s" % uuid.uuid4().hex
    with open(output_path, "a", encoding="utf-8") as output:
        output.write("%s<<%s\n%s\n%s\n" % (name, delimiter, value, delimiter))


def workflow_error(message):
    escaped = message.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
    print("::error::%s" % escaped)


def main():
    event_path = os.environ.get("GITHUB_EVENT_PATH")
    if not event_path:
        raise RuntimeError("GITHUB_EVENT_PATH is not set")
    with open(event_path, encoding="utf-8") as event_file:
        event = json.load(event_file)

    pull_request = event["pull_request"]
    if pull_request.get("draft"):
        print("PR is in draft state, skipping description quality check")
        write_output("quality", "valid")
        return 0

    problems = validate_body(pull_request.get("body") or "")
    write_output("quality", "valid" if not problems else "invalid")
    if problems:
        write_output("problems", "\n".join("- " + p for p in problems))
        workflow_error("PR description below the writing bar: " + "; ".join(problems))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
