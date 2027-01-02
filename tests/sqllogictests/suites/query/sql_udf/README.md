# SQL UDF binding

These tests cover expression bodies declared with `AS (x) -> ...` or a typed
parameter list and `RETURNS`. Each matrix asks one question. `yes` means a
result **or error** is asserted. Search from here with, for example,
`rg '^# argument_name: before-collision, order-by$'`. A query can exercise
several cells; keep their labels together above its assertion. When adding a
row or column, mark untested combinations `gap`, not `yes`.

Run the suite from the repository root with `databend-sqllogictests --run 'tests/sqllogictests/suites/query/sql_udf/*.test'`.

## `phases.test` — `parameter_phase`

Can two reads of the same input occur on opposite sides of aggregation?
`split` passes it to two parameters. `mixed` uses one parameter twice.
The path describes how the post-aggregate reference reaches the parameter.

| use \ path | direct | nested | lambda | subquery |
|---|---|---|---|---|
| split | yes | yes | yes | yes |
| mixed | yes | yes | yes | yes |

Other sections check which calls group a SELECT, which inputs must be grouped,
declared casts, unused parameters, window syntax and independent calls.

## `aliases.test` — `argument_name`

Does a name refer to a SELECT alias or an input column? `collision` has both;
`alias` has only the alias. `before` and `after` refer to the parameter's use
in the body, not to the placement of the call.

| use-name \ clause | select | having | order-by |
|---|---|---|---|
| before-collision | yes | yes | yes |
| before-alias | yes | yes | yes |
| after-collision | yes | yes | yes |
| after-alias | yes | yes | yes |

## `keys.test` — `key_site`

Where is the full key expression or `grouping()` call written? The caller
can pass a key's value. The definition cannot assemble a caller's key from
ungrouped columns. See also [grouping sets](../grouping_sets/README.md) for
key identity, including literal keys in scalar UDF calls.

| form \ site | argument | body |
|---|---|---|
| arithmetic | yes | yes |
| rollup | yes | yes |
| variant | yes | yes |
| grouping | yes | yes |

## `subqueries.test` — `body_source`

What can a subquery inside the definition read? `aggregate` has a grouped
aggregate **outside** the subquery. The parameter/aggregate case is shared
with `phases.test`. A separate control reads a table in a call-site argument.

| source \ body | scalar | aggregate |
|---|---|---|
| parameter | yes | yes |
| local-cte | yes | yes |
| caller-cte | yes | yes |
| table | yes | yes |
| table-function | yes | yes |
| stage | yes | yes |
| materialized-cte | yes | yes |

## `script_scope.test` — `script_scope`

Which names belong to the caller? `immediate` is an EXECUTE IMMEDIATE local;
`local` and `parameter` belong to a stored procedure. The scalar case uses
its parameter in a DECLARE initializer, then passes the local to a second call.

| reference \ source | immediate | local | parameter |
|---|---|---|---|
| scalar | yes | yes | yes |
| aggregate | yes | yes | yes |
| argument-lambda | yes | shared | yes |
| argument-subquery | yes | shared | yes |
| body-lambda | yes | shared | yes |
| body-column | yes | shared | yes |
| ambiguous | yes | shared | yes |

`shared` means no separate assertion: both entries compile locals through
`compile_block`, so the `immediate` case exercises that path. Procedure
parameters are injected separately. `body-*` checks that names inside the UDF
do not capture the caller's variable; `ambiguous` checks a real input column
collision at the call site. HAVING and sequence names are additional controls.
See [procedure tests](../../base/15_procedure/) for procedure behavior itself.

## Checklists

- `scalar.test`: untyped and typed arguments, NULL, return casts, unused
  arguments, long IN lists and lambda capture.
- `runtime.test`: JavaScript wrappers, filters, lambda bodies and subquery
  captures of script and async calls. Server captures use the fixture in
  `udf_server/udf_server_test.test`. Standalone JavaScript and SQL table functions
  remain in `base/03_common/03_0013_select_udf.test`.

Plan assertions live in `src/query/sql/tests/it/semantic/binder_nested_udf.txt`.
