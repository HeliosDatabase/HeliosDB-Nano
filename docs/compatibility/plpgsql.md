# PL/pgSQL compatibility

This page is about **`DO` blocks**. HeliosDB Nano accepts `DO $$ … $$` / `DO LANGUAGE plpgsql $tag$ … $tag$` blocks and executes **plain SQL** statement bodies. Full PL/pgSQL control flow (variables, `FOR … IN SELECT … LOOP`, `IF`/`ELSE`, `RAISE`, `EXCEPTION`) is **not** interpreted.

When a DO block contains PL/pgSQL syntax, the server returns a clear error — it does **not** silently no-op, which would corrupt migrations that rely on the block running.

> **`CREATE FUNCTION` is a different, and worse, story.** Nothing on this page implies
> that a `CREATE FUNCTION … LANGUAGE plpgsql AS $$ … $$` body is interpreted or that the
> function can be called. It cannot. See
> ["Named routines"](#named-routines-create-function--create-procedure) below.

## Supported

- `DO $$ BEGIN <plain SQL>; <plain SQL>; END $$;`
- `DO $tag$ BEGIN <plain SQL>; END $tag$;`
- `DO LANGUAGE plpgsql $$ <plain SQL> $$;`

Bodies may contain `CREATE`, `ALTER`, `DROP`, `INSERT`, `UPDATE`, `DELETE`, and `SELECT` statements separated by `;`. Each runs as its own implicit transaction.

## Not supported

- `DECLARE <name> <type>;` — variables
- `FOR <var> IN SELECT … LOOP` / `FOR <i> IN 1..n LOOP` — loops
- `IF <cond> THEN … ELSIF … END IF;` — conditionals
- `WHILE <cond> LOOP … END LOOP;`
- `RAISE NOTICE | EXCEPTION | WARNING …;`
- `RETURN`, `PERFORM`, `EXIT`, `CONTINUE`
- `EXCEPTION WHEN … THEN … END;` — block-level error handling
- Variable assignment (`<var> := <expr>`)
- Cursors (`DECLARE cur CURSOR FOR …; FETCH …`)

## Error message

When HeliosDB Nano detects PL/pgSQL control-flow tokens in a DO block body, it returns:

```
ERROR:  PL/pgSQL control flow (`<KEYWORD>`) inside DO blocks is not yet
        supported in HeliosDB Nano. Rewrite the block as plain SQL, or
        execute each statement separately.
        See: docs/compatibility/plpgsql.md
```

`<KEYWORD>` is the first control-flow token we spotted, chosen to help you locate the offending line.

## Named routines (`CREATE FUNCTION` / `CREATE PROCEDURE`)

Everything above concerns anonymous `DO` blocks. Named routines are a separate surface
with separate — and more severe — limits.

### `CREATE FUNCTION`: scalar calls work

The function is registered, **persisted** (`meta:function:<name>`, reloaded into the
registry at every open, so it survives a restart) and callable in scalar position:

```sql
CREATE FUNCTION dbl(x INTEGER) RETURNS INTEGER AS $$ SELECT $1 * 2 $$ LANGUAGE sql;

SELECT dbl(21);                            -- 42
SELECT public.dbl(21);                     -- 42
SELECT id, dbl(id) FROM t;                 -- per row
SELECT id FROM t WHERE dbl(id) = 2;        -- filters
-- and identically through bound parameters:
SELECT dbl($1);                            -- 42 with $1 = 21
```

In the `heliosdb-nano repl` shell a body can be typed over several lines or piped from a file:
the shell cuts its input at the semicolons outside quotes, dollar quotes and comments (the rule
the PostgreSQL wire uses), so the `END;` inside `$$ ... $$` does not end the statement.

**In a `LANGUAGE sql` body the `$` sigil is required**: `$1` / `$name`. A bare parameter
name there is a column reference and fails with `Column 'x' not found in schema`. A
`LANGUAGE plpgsql` body writes parameters and variables by their bare names, as PostgreSQL
does — see ["PL/pgSQL bodies"](#plpgsql-bodies-the-postgresql-way) below.

Both DML executor families register and invoke: `db.execute()` (psql simple query, the
whole MySQL wire, the REPL) and `db.execute_params()` (the PostgreSQL **extended**
protocol — psycopg server-side bind, JDBC, sqlx, Drizzle, node-postgres). Before this,
the params family had no `CreateFunction` arm at all: the statement reported success with
one row affected and registered nothing.

Recursion is bounded by `[session] udf_max_call_depth` in `config.toml` (default 32); a
self-recursive body fails with an explicit depth-limit error instead of exhausting the
thread stack. On the **embedded API and the REPL**, calling a function inside an explicit
`BEGIN` is refused with an error — the body re-enters the executor and would deadlock on
the global (non-reentrant) transaction lock. A wire `BEGIN` is a per-session transaction
and is unaffected; as with `CALL`, the body does not join the caller's transaction.

#### PL/pgSQL function bodies

A function body is PL/pgSQL as described under
["PL/pgSQL bodies"](#plpgsql-bodies-the-postgresql-way): declarations with defaults, SQL
statements, control flow, `RAISE`, `EXCEPTION` blocks, `EXECUTE` and cursor variables.

```sql
CREATE FUNCTION post_count(uid INTEGER) RETURNS INTEGER AS $$
DECLARE cnt INTEGER;
BEGIN
    SELECT COUNT(*) INTO cnt FROM posts WHERE author_id = uid;
    RETURN cnt;
END;
$$ LANGUAGE plpgsql;
```

**REFUSED with an explicit error inside a function body**: `RETURN NEXT` / `RETURN QUERY`
(set-returning functions), `CALL` and `PRINT`.

#### Still not implemented

```sql
SELECT * FROM dbl(21);                     -- ERROR: Table 'dbl' does not exist (no set-returning functions)
CALL dbl(21);                              -- ERROR: Procedure 'dbl' does not exist (separate namespaces)
PERFORM dbl(21);                           -- ERROR: SQL parse error (PERFORM is not a statement)
SELECT reporting.dbl(21);                  -- ERROR: Unknown scalar function (only `public.` qualifies)
```

`SELECT * FROM f()` is blocked by the fixed table-function whitelist
`generate_series | unnest` (`Planner::is_table_function`), and `RETURNS TABLE(...)`'s
column list is still discarded at plan time — lifting either needs a return-signature slot
on `StoredFunction`, which is a bincode-positional WAL/`meta:` payload. There is also no
overload resolution: the registry keys on the lowercase name alone, so
`f(int)` and `f(text)` collide with `Function 'f' already exists`.

A registered function or procedure is listed in `pg_proc` (name, schema, language, argument
and return types, body). `information_schema.routines` and `information_schema.parameters`
still return zero rows (see [`information_schema` compatibility](information_schema.md)), and
`POST /rest/v1/rpc/<fn>` is still HTTP 501.

### `CREATE PROCEDURE`: works, with one rule

Syntax is Nano's own: `CREATE [OR REPLACE] PROCEDURE name(params) LANGUAGE lang AS $$body$$`.
`CALL` executes the body **and binds the call's arguments into it**, in **both**
`LANGUAGE sql` and `LANGUAGE plpgsql` bodies. The two languages name their parameters
differently.

> **Fixed since 4.11.0 — `CALL` used to run nothing over the extended protocol.** Nano has two
> DML executor families. `db.execute()` (psql simple-query, the whole MySQL wire, the REPL, the
> embedded API) had a real `CALL` handler; `db.execute_params()` — the PostgreSQL **extended**
> protocol (psycopg with server-side bind, JDBC, sqlx, Drizzle, node-postgres) and every
> REST/BaaS write — did not. On that path `CALL p()` returned success with `1` row affected,
> **never ran the body**, and reported success even for a procedure that did not exist. Both
> families now dispatch to one shared implementation, and `CALL` reports **0** rows affected
> (PostgreSQL's `CALL` command tag carries no row count). If you relied on a procedure invoked
> from an extended-protocol driver or through `/rest/v1`, re-check that its work actually
> happened.

**In a `LANGUAGE sql` body, reference parameters with the `$` sigil**, by name (`$p_id`) or
positionally (`$1`); a bare name there is a column reference. **In a `LANGUAGE plpgsql` body,
write the bare name**, as in PostgreSQL (see
["PL/pgSQL bodies"](#plpgsql-bodies-the-postgresql-way)); the `$` spelling keeps working there
too.

```sql
CREATE TABLE audit (id INTEGER, op TEXT);

-- By name.
CREATE PROCEDURE log_named(p_id INTEGER, p_op TEXT) LANGUAGE sql
    AS $$INSERT INTO audit VALUES ($p_id, $p_op)$$;
CALL log_named(42, 'hello');   -- OK → (42, 'hello') inserted

-- Positionally. Same result.
CREATE PROCEDURE log_pos(p_id INTEGER, p_op TEXT) LANGUAGE sql
    AS $$INSERT INTO audit VALUES ($1, $2)$$;
CALL log_pos(7, 'seven');      -- OK → (7, 'seven') inserted

-- LANGUAGE plpgsql: the bare name (or, as before, `$p_id` / `$1`).
CREATE PROCEDURE log_pg(p_id INTEGER) LANGUAGE plpgsql
    AS $$BEGIN INSERT INTO audit VALUES (p_id, 'x'); END$$;
CALL log_pg(7);                -- OK → (7, 'x') inserted
```

A zero-parameter body works, and a body that never mentions its parameter succeeds while
silently discarding the argument.

Substitution of the `$` spelling is **literal-aware**: a `$`-token inside a `'string literal'`, an `E'…'` escape
string, a `"quoted identifier"`, a `--` or `/* … */` comment, or a `$tag$ … $tag$` block is
data, not a placeholder, and is passed through untouched. Names use longest-match, so `$p` can
never capture the prefix of `$p_id` and `$1` can never capture the prefix of `$10`, in any
declaration order. Substituted values are never re-scanned, so argument data cannot influence
the interpolation of another placeholder. A placeholder that resolves to nothing is left
verbatim on purpose, so a typo still fails loudly downstream.

What fails:

```sql
-- A bare name fails in a LANGUAGE sql body — the `$` is required there.
CREATE PROCEDURE bad1(n INTEGER) LANGUAGE sql AS $$INSERT INTO audit VALUES (n, 'x')$$;
CALL bad1(7);   -- ERROR: Column 'n' not found in schema

-- In a PL/pgSQL body a name that is a variable AND a column of the statement's table
-- is ambiguous, as in PostgreSQL.
CREATE PROCEDURE bad2(id INTEGER) LANGUAGE plpgsql
    AS $$BEGIN UPDATE audit SET op = 'x' WHERE id = 1; END$$;
CALL bad2(7);   -- ERROR 42702: column reference "id" is ambiguous

-- A placeholder that names nothing stays verbatim and reaches the planner.
CREATE PROCEDURE bad3(p_id INTEGER) LANGUAGE sql AS $$INSERT INTO audit VALUES ($oops, 'x')$$;
CALL bad3(7);   -- ERROR: Invalid parameter placeholder: $oops. Expected format: $1, $2, etc.
```

**Why.** The `$` spelling goes through one shared scanner, `src/sql/interpolate.rs`, in both
languages. Because the scanner matches only `$`-prefixed tokens, a bare `n` in a
`LANGUAGE sql` body survives and reaches the planner as a column reference. A PL/pgSQL body
then has its bare variable names bound as parameters of each statement.

### PL/pgSQL bodies, the PostgreSQL way

A `LANGUAGE plpgsql` body of a function or a procedure supports:

- **Bare names.** A parameter or variable is written by its name in every expression and in
  `SELECT`, `INSERT`, `UPDATE` and `DELETE` statements. Its value is bound as a parameter of
  the statement (`$1`, `$2`, …) and never becomes part of the statement text, so a value such
  as `'; DROP TABLE t; --` is data. A name that is both a variable and a column of a table the
  statement reads is refused with `42702` (ambiguous), PostgreSQL's default: write
  `table.column` for the column, `routine_name.variable` or `block_label.variable` for the
  variable. A body that uses the `$name` / `$1` spelling keeps the older rule for its bare names
  in that statement (a bare name is the column).
- **Records.** `r RECORD`, `r table%ROWTYPE`, `x table.column%TYPE`, `r.field`,
  `SELECT … INTO [STRICT] targets` (`P0002` for no row, `P0003` for more than one),
  `INSERT / UPDATE / DELETE … RETURNING … INTO targets`, `FOR r IN query LOOP`, `PERFORM`.
- **`FOUND`** (false until a statement sets it) and **`GET DIAGNOSTICS n = ROW_COUNT`**.
- **`RAISE`**: `RAISE [level] 'format %', args [USING ERRCODE | MESSAGE | DETAIL | HINT = …]`,
  `RAISE condition_name`, `RAISE SQLSTATE 'code'`, and a bare `RAISE` inside a handler. The
  message, SQLSTATE, detail and hint reach the client; `NOTICE`, `WARNING` and `INFO` arrive as
  notices.
- **`EXCEPTION WHEN condition [OR …] THEN`** with condition names (`unique_violation`,
  `no_data_found`, `too_many_rows`, `division_by_zero`, …), `SQLSTATE 'code'` and `OTHERS`;
  `SQLSTATE` and `SQLERRM` inside the handler. A block that catches an error is undone to its
  start.
- **Dynamic SQL**: `EXECUTE command [INTO [STRICT] targets] [USING values]`; the `USING`
  values are bound as `$1`, `$2`, … of the command.
- **Cursor variables**: `c CURSOR [(arguments)] FOR query`, `c refcursor`, `OPEN c`,
  `OPEN c(arguments)`, `OPEN c FOR query`, `FETCH [direction FROM] c INTO targets`, `MOVE`,
  `CLOSE c`, and `FOR r IN c [(arguments)] LOOP`. An open cursor variable is a cursor of the
  session (listed in `pg_cursors`, bounded by `[session] cursor_max_rows`).

Limits: `GET DIAGNOSTICS` knows `ROW_COUNT` only; `RAISE … USING` knows `MESSAGE`, `DETAIL`,
`HINT` and `ERRCODE`; `RETURNING … INTO STRICT`, `OPEN … FOR EXECUTE`, `FETCH` / `MOVE` by more
than one row inside a routine, and `RETURN NEXT` / `RETURN QUERY` are refused with an explicit
error. A bare variable is bound in queries and in `INSERT` / `UPDATE` / `DELETE`; in another
statement kind write `$name`. A cursor a routine leaves open is closed when the routine ends.

**Limitation — `CALL` inside an explicit transaction, embedded API and REPL only.** A procedure
body runs by re-entering the executor, which re-takes the process-wide transaction lock; that
lock is not reentrant, so `db.execute("BEGIN")` followed by `CALL p()` used to **hang the
calling thread**. It is now refused with an error naming the procedure and stating that the body
did not run. Issue the `CALL` outside the transaction, or inline the body as ordinary
statements. A `BEGIN` over the PostgreSQL or MySQL **wire** opens a per-session transaction,
which does not use that lock, and is unaffected.

**Behaviour to know — a procedure body does not join its caller's transaction.** Body statements
are executed through a fresh autocommit path, so under a wire `BEGIN` (or the embedded RAII
`db.begin_transaction()` handle) the body's writes commit independently and survive a
`ROLLBACK` of the enclosing transaction. This is long-standing behaviour, not new; it is tracked
in `docs/plans/ROADMAP_V5.md` §2.11.

Within that rule a procedure is a legitimate replacement for a trigger. It is **not** a
replacement for a callable function — the body is a SQL statement to run, not an expression to
evaluate, and `CALL` returns no value.

## Migration patterns

### Backfill loop → plain SQL `UPDATE … FROM`

Common Drizzle / Prisma migration:

```sql
DO $$
DECLARE u RECORD;
BEGIN
  FOR u IN SELECT id, email FROM users LOOP
    INSERT INTO user_profile (user_id, display_name)
    VALUES (u.id, u.email);
  END LOOP;
END $$;
```

Rewrite as a single `INSERT … SELECT`:

```sql
INSERT INTO user_profile (user_id, display_name)
SELECT id, email FROM users;
```

### Conditional index creation → `CREATE INDEX IF NOT EXISTS`

```sql
-- Not supported
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_indexes WHERE indexname = 'users_email_idx') THEN
    CREATE INDEX users_email_idx ON users(email);
  END IF;
END $$;

-- Use instead
CREATE INDEX IF NOT EXISTS users_email_idx ON users(email);
```

### Conditional data load → `INSERT … ON CONFLICT DO NOTHING`

```sql
-- Not supported
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM tenants WHERE id = 'default') THEN
    INSERT INTO tenants (id, name) VALUES ('default', 'Default Tenant');
  END IF;
END $$;

-- Use instead
INSERT INTO tenants (id, name) VALUES ('default', 'Default Tenant')
ON CONFLICT (id) DO NOTHING;
```

## Follow-up

A minimal PL/pgSQL interpreter is tracked as a follow-up, as is wiring the function
registry into the expression evaluator so `CREATE FUNCTION` becomes callable at all.
Priority depends on customer demand — if you hit a real migration that doesn't fit the
patterns above, open an issue with the block and we'll either adjust the rewrite recipes
or fast-track the interpreter.
