I hereby agree to the terms of the CLA available at: https://docs.databend.com/dev/policies/cla/

## Summary

<!--
Keep the Summary concise and clear. Avoid long blocks of prose.

Prefer short bullets for changes and a small table for comparisons or test results. For behavior changes, compare `main` and this PR for the same input or workload. A small ASCII diagram can help when the execution path changes.
Explain why the change matters and how you validated it.
Benchmark results must run on S3 storage (real S3 or MinIO) and state the backend; local FS results are rejected.
Do NOT paste model transcripts, long logs, or stack traces here - link a gist or use <details>.
The automated PR Assistant checks reject bloated, repetitive, or template-placeholder descriptions.

- fixes: #[Link the issue here]
-->

## Tests

- [ ] Unit Test
- [ ] Logic Test
- [ ] Benchmark Test
- [ ] No Test - _Explain why_

## Type of change

<!-- Select all that apply. -->
- [ ] Bug fix
- [ ] Feature or behavior change
- [ ] Performance improvement
- [ ] Refactor or cleanup
- [ ] Tests, CI, or build
- [ ] Dependency or tooling update
- [ ] Documentation
- [ ] Other — describe in Summary

## Compatibility

- [ ] Breaking change — describe the impact and migration in Summary

## Harden Review

Before merge, review the PR using the [Harden skill](https://github.com/evotai/evot-skills/blob/main/skills/harden/SKILL.md). Record the result below.

- [ ] Passed (no open P0 or P1 issues)
- Models: <!-- List the models used, or None for a human-only review. -->

## AI assistance

<!--
See AI_POLICY.md. Agent-opened PRs are welcome; a responsible human on the author side must own the change.
The responsible human is NOT the reviewer — it is the submitter-side owner who has read the diff,
can explain each change, and will answer questions during review.
Write "None" for AI usage if no AI was involved.
-->

- AI usage: <!-- Describe the assistance and affected scope without product/model/provider names, or write "None" -->
- Responsible human: <!-- @github-id — author-side owner: has read every line, can explain each change, answers questions during review, owns follow-up fixes -->
- [ ] The responsible human has read every line of this diff and can explain each change
