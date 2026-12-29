### Fixed

**A single request can no longer end the server by its size or its nesting**

These requests now work, or are refused with an error that the client sees, and the server and the other sessions go on:

- A `LIMIT` or `OFFSET` with a very large number. The number no longer decides how much memory is reserved.
- A parameter number above 65535 (`42P18`) and an array of more than six dimensions (`54000`), as in PostgreSQL.
- Thousands of `AND`, `OR`, `UNION`, `INTERSECT`, `&` or `|` in a row, a `VALUES` list with thousands of rows, a document with thousands of words given to `plainto_tsquery`. They work now. A `tsquery` of more than about 60 words used to be stored but matched nothing.
- Other statements that are deeper than the server can read: long chains of `+`, `||` or casts, thousands of joined tables, views on views, routine blocks inside blocks, brackets in a `tsquery` or an SQL/JSON path. They are refused with `54001`, "stack depth limit exceeded", as in PostgreSQL. A statement with more than 50 nested brackets reported `42601` before and reports `54001` now.
- GraphQL documents nested deeper than 500 levels, and default values of variables that repeat each other into more than a million values, are refused with status 400. A fragment may contain itself, as before: where the data ends it, it is answered, and otherwise the answer ends with an error at 500 levels. A fragment that is spread twice in one selection set counts once, as the GraphQL specification says.
- DynamoDB expressions with too many nested brackets or functions are refused with a `ValidationException`.
- Values with long common beginnings in a text column with an index: any number of them can be stored, found and deleted.

`EXPLAIN` of a statement that joins ten or more tables failed, because its estimate of the rows did not fit a number. It shows the plan now, and `EXPLAIN` of a statement that is too deep is refused with `54001` as well.

The time to plan a query no longer doubles with each condition of a `WHERE a AND b AND c …`. With more than eight conditions, those without a subquery are now always asked first, so a subquery that depends on the row runs only for the rows they keep.

**For administrators:** the threads that run statements have stacks of 16 MiB instead of 2 MiB. Only the part a statement uses takes memory, but the virtual size of the process (`VSZ`) grows by 14 MiB for each such thread. With `vm.overcommit_memory = 2` the whole size counts against the commit limit (`vm.overcommit_ratio` or `vm.overcommit_kbytes`), and with a limit of the address space (`ulimit -v`, `LimitAS=`) against that one: raise them before the upgrade if they are close.

Tests: `tests/advanced_sql_test.rs`, `tests/pagination_tests.rs`, `tests/fts_tests.rs`, `tests/cte_hardening_tests.rs`, `tests/subquery_hardening_tests.rs`, `tests/explain_sql_test.rs`, `tests/pg18_wave3_types_jsonpath_icu.rs`, `tests/plpgsql5_constructs_and_exceptions.rs`, `tests/graphql_v1_e2e.rs`, `tests/dynamodb_http_e2e.rs`.
