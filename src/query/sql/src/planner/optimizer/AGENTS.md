# Optimizer Guide

This file applies to optimizer work under this directory. Follow the parent
query and SQL-area guidance for general development and validation rules.

## Rule Testing

- Use [`push_down_filter_window.rs`](../../../tests/it/optimizer/push_down_filter_window.rs)
  as the reference pattern for optimizer rule tests.
- Start rule behavior tests from SQL and run the production optimizer
  pipeline. Record in a module-local golden file the plans that show the
  optimizer's overall effect for each case, and decide per case rather than
  emitting a fixed set of plans. The optimized plan is usually enough: if
  preceding phases stop producing the rule's pattern, the rewrite disappears
  from it and the golden changes. Add the raw plan or another plan only when
  it shows something the optimized plan does not.
- The raw plan is binder output, not the rule's input, so it does not by
  itself show that preceding phases produce the pattern. A plan printed from a
  partial pipeline rebuilt in the test repeats the production pass order and
  can drift from it; weigh that cost before relying on one.
- Review the complete optimized-plan golden. A rule test should cover the
  intended rewrite together with its interaction with subsequent rules, not
  only assert the presence of one operator.
- Include positive and negative SQL cases when a rewrite has semantic
  preconditions. Give each case a name and description that state the intended
  optimizer outcome.
- If changes to preceding phases make an intermediate pattern unreachable,
  revise or reconsider the SQL case. Do not preserve an obsolete pattern by
  replacing the test with a manually constructed `SExpr`.
- Do not use manually constructed complete `SExpr` trees as the primary
  evidence for rule correctness. Direct Rust unit tests remain appropriate for
  pure helpers, scalar-expression rewrites, column-set calculations, and local
  invariants that do not depend on optimizer phase ordering.
- Use the [shared optimizer replay data](../../../test-support/data/README.md)
  when a case needs reusable table fixtures, statistics, or physical-plan
  output. Add SQL logic test coverage when the rewrite affects user-visible
  results, output columns, or NULL semantics.
