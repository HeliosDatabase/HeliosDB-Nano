# PL/pgSQL compatibility

This page is about **`DO` blocks**. HeliosDB Nano runs `DO $$ … $$`, `DO $tag$ … $tag$`, `DO '…'` and `DO LANGUAGE plpgsql …` blocks through the same PL/pgSQL interpreter that runs stored procedures, on every route: the embedded `execute()` / `execute_params()`, the shell and script files, and the PostgreSQL simple and extended protocol.

> **`CREATE FUNCTION` has limits of its own.** See
> ["Named routines"](#named-routines-create-function--create-procedure) below.

## Supported

- `DECLARE` with defaults, `:=` assignments, `IF` / `ELSIF` / `ELSE`, `CASE`, `LOOP`, `WHILE`, numeric `FOR` and `FOR … IN <query>`, `EXIT` / `CONTINUE [WHEN]`, `PERFORM`, `SELECT … INTO`, nested `BEGIN … END`.
- Variables are written with the `$` sigil inside SQL statements and expressions (`WHILE $i < 3 LOOP i := $i + 1; … END LOOP;`), as in procedure bodies.
- The block runs in the statement's transaction: inside `BEGIN … ROLLBACK` its writes are rolled back; an autocommit block that fails leaves none of its rows. DDL inside a block is not undone by a later failure (DDL is not transactional in HeliosDB Nano).
- Over the PostgreSQL wire, a block of plain SQL statements (with the `EXCEPTION WHEN <condition> THEN NULL` shape that migration tools emit) keeps running statement by statement as before; a block with declarations or control flow goes to the interpreter.
- Only `plpgsql` runs: `DO LANGUAGE <other>` is refused with `language "<other>" does not exist`.

## Not supported

- The limits of the interpreter on this release apply (see the named-routine section below).

## Named routines (`CREATE FUNCTION` / `CREATE PROCEDURE`)

Everything above concerns anonymous `DO` blocks. Named routines are a separate surface
with separate — and more severe — limits.

### `CREATE FUNCTION`: scalar calls work, under the `$`-sigil rule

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

**The `$` sigil is mandatory**, exactly as it is for procedure bodies: `$1` / `$name`.
A bare parameter name is a column reference and fails with
`Column 'x' not found in schema`. That is deliberate — a variable must never silently
shadow a column — and it applies to `LANGUAGE sql` and `LANGUAGE plpgsql` alike.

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

Supported: a `DECLARE` section without initialisers, SQL statements,
`SELECT … INTO <var>`, nested `BEGIN … END` blocks, and `RETURN <expr>` (the expression is
`$`-interpolated and then evaluated as SQL).

```sql
CREATE FUNCTION post_count(uid INTEGER) RETURNS INTEGER AS $$
DECLARE cnt INTEGER;
BEGIN
    SELECT COUNT(*) INTO cnt FROM posts WHERE author_id = $uid;
    RETURN $cnt;
END;
$$ LANGUAGE plpgsql;
```

**REFUSED with an explicit error inside a function body**: `IF` / `CASE` / `LOOP` /
`WHILE` / `FOR`, `:=` assignment, `DECLARE v INT := …`, `RAISE`, `EXIT` / `CONTINUE`,
cursors, `EXECUTE` of dynamic SQL, `RETURN NEXT` / `RETURN QUERY` and `EXCEPTION`
handlers. The reason is specific and worth knowing:
`ProceduralParser::parse_expression` does not build an expression tree — it captures the
expression's raw *source text*. An `IF <cond> THEN` would therefore evaluate to a string,
never to `true`, and would silently take the ELSE branch. Refusing is strictly better than
that wrong answer. (`CREATE PROCEDURE` bodies are deliberately NOT gated, so nothing that
ships today breaks; the parser is the real fix — ROADMAP_V5 §2.9.)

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

A registered function is still invisible to introspection: `information_schema.routines`,
`information_schema.parameters` and `pg_proc` return zero rows (see
[`information_schema` compatibility](information_schema.md)), and
`POST /rest/v1/rpc/<fn>` is still HTTP 501.

### `CREATE PROCEDURE`: works, with one rule

Syntax is Nano's own: `CREATE [OR REPLACE] PROCEDURE name(params) LANGUAGE lang AS $$body$$`.
`CALL` executes the body **and binds the call's arguments into it**, in **both**
`LANGUAGE sql` and `LANGUAGE plpgsql` bodies, provided you follow one rule.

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

**The rule — reference parameters and `DECLARE`d variables with the `$` sigil**, by name
(`$p_id`) or positionally (`$1`). A bare name is always a column reference. (PostgreSQL itself
resolves bare PL/pgSQL variable names; Nano deliberately does not, so that a variable can never
silently shadow a column.)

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

-- LANGUAGE plpgsql, same sigil, same result. (New: through 4.10.2 a plpgsql body
-- substituted nothing — `$p_id` errored `Invalid parameter placeholder` and `$1`
-- errored `Parameter $1 not provided`.)
CREATE PROCEDURE log_pg(p_id INTEGER) LANGUAGE plpgsql
    AS $$BEGIN INSERT INTO audit VALUES ($p_id, 'x'); END$$;
CALL log_pg(7);                -- OK → (7, 'x') inserted
```

A zero-parameter body works, and a body that never mentions its parameter succeeds while
silently discarding the argument.

Substitution is **literal-aware**: a `$`-token inside a `'string literal'`, an `E'…'` escape
string, a `"quoted identifier"`, a `--` or `/* … */` comment, or a `$tag$ … $tag$` block is
data, not a placeholder, and is passed through untouched. Names use longest-match, so `$p` can
never capture the prefix of `$p_id` and `$1` can never capture the prefix of `$10`, in any
declaration order. Substituted values are never re-scanned, so argument data cannot influence
the interpolation of another placeholder. A placeholder that resolves to nothing is left
verbatim on purpose, so a typo still fails loudly downstream.

What fails:

```sql
-- A bare name fails in EITHER language — the `$` is required.
CREATE PROCEDURE bad1(n INTEGER) LANGUAGE sql AS $$INSERT INTO audit VALUES (n, 'x')$$;
CALL bad1(7);   -- ERROR: Column 'n' not found in schema

CREATE PROCEDURE bad2(n INTEGER) LANGUAGE plpgsql
    AS $$BEGIN INSERT INTO audit VALUES (n, 'x'); END$$;
CALL bad2(7);   -- ERROR: Column 'n' not found in schema

-- A placeholder that names nothing stays verbatim and reaches the planner.
CREATE PROCEDURE bad3(p_id INTEGER) LANGUAGE sql AS $$INSERT INTO audit VALUES ($oops, 'x')$$;
CALL bad3(7);   -- ERROR: Invalid parameter placeholder: $oops. Expected format: $1, $2, etc.
```

**Why.** Both languages go through one shared scanner, `src/sql/interpolate.rs`. The
`LANGUAGE sql` path calls it from `execute_sql_procedure` (`src/sql/functions.rs`) with the
call's declared parameters and arguments; the `LANGUAGE plpgsql` path calls it from
`ExecutionContext::interpolate` (`src/sql/procedural/runtime.rs`) with the procedural variable
scope plus the call's arguments, immediately before each body statement is executed. Because
the scanner matches only `$`-prefixed tokens, a bare `n` survives and reaches the planner as a
column reference.

**Limitation — `:=` assignments.** The procedural expression parser does not evaluate
expressions; it stores the raw expression TEXT. So a local assigned with `v := a + 1` holds the
string `a + 1`, and `$v` interpolates that text quoted, not a computed value. Parameter
references are the reliable case. `EXECUTE '<dynamic sql>'` is *not* interpolated, matching
PostgreSQL.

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
