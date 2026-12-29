# Grouped SELECT and grouping sets tests

Results of grouped SELECTs and grouping sets. Plan shapes are in
`src/query/sql/tests/it/semantic/binder_grouping.txt`, and names in GROUP BY
in the `group_by_alias` alias matrix of the binder tests.

Two questions are matrices, whose values are defined in the header of their
file. Each case is labeled with its cell, so `rg 'key_domain: subquery, alias'`
finds it; the outcome is in the assertion, not in the label. The other files
are checklists by `##` section.

## `key_domain.test`: what a key of grouping sets may hold

| node \ written | expression | alias | position | inside-key | next-to-subquery | derived-column |
|---|---|---|---|---|---|---|
| subquery | yes | yes | yes | yes | n/a | yes |
| ordinary-only | yes | yes | yes | yes | yes | yes |
| no-identity | yes | yes | yes | yes | yes | yes |

## `key_reference.test`: which value a node reads after the aggregate

| form \ place | direct | subquery | lambda-body |
|---|---|---|---|
| key | yes | yes | yes |
| respelled-key | yes | yes | yes |
| like-key | yes | yes | yes |
| not-key | yes | yes | yes |
| alias-to-key | yes | yes | n/a |
| alias-to-not-key | yes | yes | n/a |
| access-past-key | yes | yes | yes |
| constant-key | yes | yes | yes |

## Checklists

- `group_by.test`: naming keys, keys over aliases, names in GROUP BY, GROUP BY
  ALL, ordinary keys computed from other keys.
- `ordinary_keys.test`: what an ordinary key may hold that a key of grouping
  sets may not.
- `clauses.test`: which side of the aggregate each clause and node is on, and
  binding after it.
- `aggregation.test`: what makes a SELECT aggregate, columns outside
  aggregates, `grouping()`. For aggregates inside SQL UDFs, see the
  [SQL UDF matrices](../sql_udf/README.md).
- `null_injection.test`: values under every execution strategy.
- `correlated.test`: correlated subqueries and grouping sets.
- `cte_consumers.test`, `cte_local_plan.test`: CTE readers of the UNION
  rewrites.

## Known gaps

None is listed now. List here a case that a checklist lacks.

When a case fills a cell or a gap, or a new value opens one, update the table
or the list.
