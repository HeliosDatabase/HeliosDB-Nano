**PL/pgSQL bodies are written the PostgreSQL way: bare variable names, records, `FOUND`, `RAISE`, `EXCEPTION` blocks, dynamic SQL.**

What was wrong or missing: a routine body had to write `$name` for a parameter or variable (a bare name
was read as a column), and the value was written into the statement text. `RAISE` lost its SQLSTATE,
detail and hint; `EXCEPTION` blocks did not undo the block; record variables, `SELECT … INTO STRICT`,
`RETURNING … INTO`, `GET DIAGNOSTICS`, `FOUND` and `EXECUTE … USING` were missing; a function body
refused `RAISE`, `EXECUTE` and `EXCEPTION`.

What happens now, in `LANGUAGE plpgsql` bodies of functions and procedures:

- A parameter or variable is written by its bare name in every expression and in `SELECT`, `INSERT`,
  `UPDATE` and `DELETE` statements of the body. Its value is bound as a parameter of the statement; it
  never becomes part of the statement text. A name that is both a variable and a column of a table the
  statement reads is refused with `42702` (ambiguous), as PostgreSQL does by default: write
  `table.column`, or `routine_name.variable` / `block_label.variable`. `$name` and `$1` keep working, and
  a body that uses them keeps the older rule for its bare names (a column).
- Record variables (`r RECORD`, `r table%ROWTYPE`, `x table.column%TYPE`), `r.field`,
  `SELECT … INTO [STRICT]` (`P0002` no rows, `P0003` more than one), `INSERT/UPDATE/DELETE … RETURNING …
  INTO`, `FOR r IN query LOOP` with a record, `PERFORM`.
- `FOUND` (false until a statement sets it) and `GET DIAGNOSTICS n = ROW_COUNT`.
- `RAISE [level] 'format %', args [USING ERRCODE | MESSAGE | DETAIL | HINT = …]`, `RAISE condition_name`,
  `RAISE SQLSTATE 'code'` and a bare `RAISE` in a handler. The message, SQLSTATE, detail and hint reach
  the client; `NOTICE`, `WARNING` and `INFO` are delivered as notices.
- `EXCEPTION WHEN condition [OR …] THEN` with condition names, `SQLSTATE 'code'` and `OTHERS`, with
  `SQLSTATE` and `SQLERRM` inside the handler. A block that catches an error is undone to its start.
- `EXECUTE command [INTO [STRICT] targets] [USING values]`: the values are bound as `$1`, `$2`, … of the
  command.

For embedders: the public `Error` enum has a new variant, `Error::Raised` (an error that carries its
own SQLSTATE, detail and hint), and is now `#[non_exhaustive]`: a `match` on it needs a wildcard arm.

Limits to know: a `LANGUAGE sql` body still needs `$1` / `$name` (a bare name there is a column). A bare
variable can be bound in a query and in `INSERT`, `UPDATE` and `DELETE`; in any other statement kind
write `$name`. `GET DIAGNOSTICS` knows `ROW_COUNT` only; `RAISE … USING` knows `MESSAGE`, `DETAIL`,
`HINT` and `ERRCODE`; `RETURNING … INTO STRICT` is refused. An `EXCEPTION` block whose routine runs
outside any transaction the engine can mark is refused when it would have to undo a write. Bodies are
read again at each call (no cache of compiled bodies).

Tests: `tests/plpgsql_pg_names_tests.rs`, `tests/sql_std_wire_tests.rs`.
