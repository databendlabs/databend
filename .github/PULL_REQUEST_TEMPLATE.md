I hereby agree to the terms of the CLA available at: https://docs.databend.com/dev/policies/cla/

## Summary

<!--
Keep Summary concise and scannable (up to 3 compact blocks; no walls of prose):
1. 1-2 sentence lead-in or 2-4 single-line bullets stating What & Why (do NOT narrate the diff file-by-file).
2. Optional minimal synthetic SQL, or `Execution Paths (main vs this PR)` ASCII diagram (short `OpA -> OpB` stage tokens only in `<= 12` lines; NO sentences, `Step N:` prose, or long parenthetical descriptions; omit if topology is unchanged).
3. Compact `main` vs `This PR` table for behavior diffs or real-S3 benchmark + non-regression metrics.

Do NOT add `Key Changes` / `Subsystems` / `Validation` / `Test Plan` sections, long prose inside diagrams, model transcripts, logs, stack traces, leftover placeholders, or customer/internal identifiers.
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
