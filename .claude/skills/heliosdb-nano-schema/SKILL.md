---
name: heliosdb-nano-schema
description: Define and inspect schema in HeliosDB-Nano. Covers CREATE/ALTER/DROP TABLE with PK/FK/UNIQUE/CHECK/DEFAULT constraints, regular and HNSW vector indexes, views, materialized views, stored procedures, and introspection through Postgres (`pg_class`, `information_schema`), SQLite (`sqlite_master`, `PRAGMA table_info`), and Nano-specific (`\d`, `\dt`, `\dS`, `\dmv`) surfaces. Also documents triggers (they run their function: what works and the limits), what user-defined functions can and cannot do (scalar calls work), and how `CREATE PROCEDURE` + `CALL` name their parameters (bare names in PL/pgSQL, the `$` sigil in `LANGUAGE sql`) — read this before proposing a trigger or a user-defined function. Use this when the user asks "create a table", "add an index", "describe", "what columns does X have", or anything about triggers, functions, or stored procedures.
allowed-tools: Bash(heliosdb-nano *), Bash(psql *), Read
---

# Schema (DDL & Introspection)

## When to use
Any DDL operation: `CREATE`, `ALTER`, `DROP` against tables/indexes/views/functions; or asking the database what schema exists. Also read this before answering any trigger, function, or stored-procedure question — triggers run their function (Recipe 5 has the working forms and the limits) and user-defined functions are **callable only in scalar position** (Recipe 6; a `LANGUAGE sql` body needs `$`-sigil parameters, a PL/pgSQL body writes bare names). `CREATE FUNCTION` works for scalar calls but NOT for `SELECT * FROM f()`, overloading, `CALL f()` or `information_schema.routines` introspection (`pg_proc` and `hdb_routines` list routines). Stored procedures *do* work, with the same parameter spelling per language.

## Verbs

| Verb | Surface | One-liner |
|------|---------|-----------|
| create table | SQL | `CREATE TABLE t (id INT PRIMARY KEY, …)` |
| alter table (multi-op) | SQL | `ALTER TABLE t ADD COLUMN c TEXT, DROP COLUMN d, RENAME e TO f` |
| drop table | SQL | `DROP TABLE [IF EXISTS] t` |
| create index | SQL | `CREATE INDEX idx_t_c ON t(c)` |
| create vector index | SQL | `CREATE INDEX vidx ON t USING HNSW (embedding) WITH (dim = 384, metric = 'cosine')` |
| drop index | SQL | `DROP INDEX [IF EXISTS] idx_t_c` (4.21.0+; MySQL's `DROP INDEX i ON t` also accepted). A PK/UNIQUE/FK backing index is **refused**. Through 4.19.0 the statement was planned as `DROP TABLE` and could destroy a table sharing the index's name; 4.20.0 made it a loud error |
| create view | SQL | `CREATE VIEW v AS SELECT …` |
| create materialized view | SQL | `CREATE MATERIALIZED VIEW mv AS SELECT … WITH (auto_refresh = true)` |
| create trigger | SQL | ✅ runs its function on every route — see Recipe 5 for the forms and the limits |
| create function | SQL | ✅ scalar calls work — `CREATE FUNCTION f(x INT) RETURNS INT AS $$ SELECT $1 * 2 $$ LANGUAGE sql` + `SELECT f(1)`. In a `LANGUAGE sql` body the `$` sigil is required (a bare `x` is a column ref); a `LANGUAGE plpgsql` body uses bare names. No `SELECT * FROM f()`, no overloading. Listed in `pg_proc`. See Recipe 6 |
| create procedure | SQL | ✅ works — `CREATE PROCEDURE p(a INT) LANGUAGE sql AS $$…$a…$$` + `CALL p(1)`. Either language: a `LANGUAGE sql` body needs the `$` sigil, a `LANGUAGE plpgsql` body writes bare names. Listed in `pg_proc`. See Recipe 6 |
| list tables | REPL / SQL | `\dt` / `SELECT * FROM pg_tables` |
| describe table | REPL / SQL | `\d t` / `PRAGMA table_info(t)` / `SELECT * FROM information_schema.columns WHERE table_name='t'` |
| list materialized views | REPL | `\dmv` |
| list system views | REPL | `\dS` |

## Recipes

### Recipe 1: Create a normalized table set with FKs and indexes
```sql
CREATE TABLE users (
    id        INTEGER PRIMARY KEY,
    email     TEXT UNIQUE NOT NULL,
    created   TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE posts (
    id         INTEGER PRIMARY KEY,
    author_id  INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    title      TEXT NOT NULL,
    body       TEXT,
    published  BOOLEAN DEFAULT FALSE
);

CREATE INDEX idx_posts_author ON posts(author_id);
CREATE INDEX idx_posts_published ON posts(published) WHERE published = TRUE;
```

Index forms (5.0+), all btree, all visible in `EXPLAIN` as `Index Scan using <name>` when a query reads through them:

- **Multi-column** `CREATE INDEX i ON t (a, b)`: every column is indexed. Used for equality on a leading run of the columns, plus a range on the next one, and for `ORDER BY a, b LIMIT n` over `NOT NULL` whole-number/text columns. A condition that skips `a` does not use it.
- **Partial** `CREATE [UNIQUE] INDEX i ON t (c) WHERE predicate`: holds only the rows the predicate is true for; a UNIQUE one constrains only those rows (the soft-delete rule `WHERE deleted_at IS NULL`). Used only when the query's `WHERE` implies the predicate (same condition, `IS NOT NULL` from a comparison, a tighter whole-number range).
- **Expression** `CREATE [UNIQUE] INDEX i ON t (lower(email))`: kept on every write, used when the query compares the same expression with a constant, may be UNIQUE. Immutable expressions only (`now()`, `random()`, subqueries: `42P17`).
- Not supported: `ON CONFLICT (…)` naming a partial or expression index's key (the conflict is a plain `23505`; a target-less `ON CONFLICT DO NOTHING` works); renaming a column a predicate or expression reads (drop the index first). On a branch, a partial or expression UNIQUE index is checked at `MERGE BRANCH`, not per write.

### Recipe 2: Multi-op `ALTER TABLE` in one statement
```sql
ALTER TABLE posts
    ADD COLUMN updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    DROP COLUMN body,
    RENAME COLUMN title TO headline;
```
The whole statement is ONE atomic write (4.42.0+): every clause, the rows any of them rewrites, the constraints, indexes, identity and column-storage records they change. Each clause is asked against the table as the clauses before it left it (a `CHECK` sees the column an earlier clause added, with its value in every row), and everything any clause can refuse is refused before anything is written: a refusal by the last clause leaves the first ones unwritten (`ADD COLUMN c INT DEFAULT 1 CHECK (c > 5)` is `23514` with no `c`), a crash leaves the statement whole or not at all, and a reader sees it before or after. A volatile default is evaluated once per row. `RENAME TO` is a statement of its own: combined with other clauses it is refused `0A000`, as in PostgreSQL. (See `src/alter_table.rs`.)

`DROP COLUMN` (and any clause list with one) and `SET STORAGE` rewrite every row, each with a version, in that one write, up to `[storage] max_atomic_rewrite_bytes` (default 256 MiB, with each live branch's copy of a rewritten row counted): above it, refused `54000`, nothing written; copy the table instead (`CREATE TABLE … AS SELECT` the columns it keeps, then `RENAME`), or raise the setting.

**What `ADD COLUMN` does with the rows that exist** (4.42.0+; PostgreSQL 11's "missing value"):

| The column's `DEFAULT` | Existing rows | Cost |
|---|---|---|
| none, or `NULL` | read `NULL` | catalog write only, any table size |
| a literal, or an expression of stable functions (`1 + 1`, `upper('x')`, `now()`): evaluated **once**, at the `ALTER`, cast as an `INSERT` would | read that one value (`now()` is the `ALTER`'s time, the same in every row) | catalog write only, any table size: **no row is rewritten** |
| volatile (`random()`, `nextval(…)`, `gen_random_uuid()`, a user function not declared `IMMUTABLE`/`STABLE`; anything not known to be stable counts): evaluated once **per row** | hold their own value | every row rewritten, in **one** atomic write with the schema, up to `[storage] max_atomic_rewrite_bytes` (default 256 MiB; the copy each live branch reading the table takes of a rewritten row counts too) |

- Above the cap: refused `54000`, nothing written. Add the column without a default, then `UPDATE` in batches. The cap counts the group, and with time travel on (the default) a rewrite writes each row two or three times: its image, its version, and a version of its previous image if none was ever written. A table of a third to a half of the cap is what fits.
- A volatile rewrite is a version of every row at the `ALTER`: a transaction or `AS OF` after it reads the values, one that began before it still reads the rows as they were, with `NULL` for the column.
- `NOT NULL` with no usable default on a table with rows: refused `23502`, nothing written. An empty table accepts it.
- A reader sees the statement before or after, never a mix, and a crash leaves one or the other.
- A row older than the column keeps its old width on disk until something updates it; every read path answers the value. `AS OF` too: a row *version* older than the column reads the value, because the plan is built from today's catalog. (`[storage] snapshot_schema_evolution = "strict"` keeps a version at its stored arity, as the rollback it is.)
- The value belongs to the column, in `meta:attmissing:{table}:{column}`: `DROP COLUMN` and `DROP TABLE` remove it, `RENAME COLUMN` and `RENAME TABLE` carry it, a standby replicates it, a dump materializes it into the rows.
- DDL is not transactional. Inside `BEGIN`, rows the transaction staged before `ADD COLUMN` take the new column at once (a volatile default is refused `0A000` under a `SAVEPOINT`), and `DROP COLUMN` re-shapes them (also refused `0A000` under a `SAVEPOINT`). Over a table the transaction has written or deleted from, these are refused `0A000`: `RENAME TO`, `SET STORAGE`, and a constraint (`ADD COLUMN … PRIMARY KEY | UNIQUE | CHECK | REFERENCES`, `ADD CONSTRAINT …`), which is validated over committed rows and so could not see them. One case runs (5.0+): a table-level `ADD [CONSTRAINT n] UNIQUE | CHECK | FOREIGN KEY` when the transaction has only INSERTED into the table (no savepoint, no column storage) validates the inserted rows with the committed ones (`23505` / `23514` / `23503`). The constraint stays after a `ROLLBACK`, so for a foreign key a committed row needs a referenced row that is committed too. `ADD … FOREIGN KEY` validates the rows the table holds, in or out of a transaction (`23503`). On the PostgreSQL wire and the embedded API the error aborts the transaction, so its writes are discarded, a `COMMIT` included (on the MySQL wire the transaction goes on): commit the rows in a transaction of their own, then run the statement. A dump restored in one transaction (`psql -1`) with `ADD CONSTRAINT` after the `COPY` has to be split there.
- `CREATE INDEX` in that same position works: the index takes the transaction's own rows, `UNIQUE` sees them (`23505`, and no index), and a `ROLLBACK` leaves the index, which stays, over the committed rows. `UNIQUE` judges the committed rows first, alone: a duplicate among them is refused even when the transaction's own changes resolve it, because a `ROLLBACK` would bring it back. Refused `0A000` under a `SAVEPOINT`, on a table with column storage, and for an HNSW index over committed rows the transaction changed.
- A prepared statement that was Described, whose result shape then changed (names or types), is refused at Execute with `0A000` `cached plan must not change result type`, with nothing having run, and `R = RevalidateCachedQuery` as PostgreSQL sends it, so asyncpg and pgjdbc prepare it again and retry: prepare it again, or Describe it again. A portal is bound by its own Describe, else by its statement's. One that was never Described runs under the new shape, unless its Bind gave one result format per column of the old width.
- On a branch, `ADD COLUMN` still copies every row the branch sees into the branch (same rules for the value), and `MERGE BRANCH … INTO main` adds the column to main by missing value, rewriting no row of main. A `NOT NULL` column with no value merges if every row of main goes with the merge (the branch deleted or changed it), and is refused `23502` before anything lands if one stays.

### Recipe 2b: The DDL migration tools emit
```sql
ALTER TABLE posts ALTER COLUMN status SET DEFAULT 'draft';        -- later INSERTs use it; rows that exist keep their values
ALTER TABLE posts ALTER COLUMN title SET NOT NULL;                -- 23502 naming the column if a row holds NULL
ALTER TABLE posts ALTER COLUMN views TYPE BIGINT USING views::BIGINT;  -- rewrites the rows in the statement's one write
ALTER TABLE posts ADD COLUMN slug TEXT GENERATED ALWAYS AS (lower(title)) STORED;
COMMENT ON TABLE posts IS 'blog posts';                            -- stored; pg_description, obj_description(), dumps carry it
REINDEX TABLE posts;                                               -- rebuilds the indexes from the rows
```
- `ALTER COLUMN` forms: `SET DEFAULT`, `DROP DEFAULT`, `SET NOT NULL`, `DROP NOT NULL`, `TYPE … [USING …]`, `ADD GENERATED … AS IDENTITY`, `DROP IDENTITY`, `SET STATISTICS`. Any other form answers `0A000` and names itself. `TYPE` is refused (0A000) for a column a view, a generated column, a vector or expression index uses; an `AS OF` read before a type change is refused, as across a rename.
- A generated column is `STORED` only (`VIRTUAL` is `0A000`): computed on INSERT and when an UPDATE sets a column it reads, `428C9` on a direct write, `42P17` for a non-immutable expression.
- `CREATE DOMAIN` and `CREATE TABLESPACE` are refused (`0A000`): declare the base type and constraints on the column.

### Recipe 3: HNSW vector index for similarity search
```sql
CREATE TABLE docs (
    id        INTEGER PRIMARY KEY,
    title     TEXT,
    embedding VECTOR(384)
);

CREATE INDEX docs_emb_idx ON docs
USING HNSW (embedding) WITH (dim = 384, metric = 'cosine');

-- Query (top-5 nearest)
SELECT id, title FROM docs ORDER BY embedding <-> $1 LIMIT 5;
```
See `heliosdb-nano-vector` for full vector-search recipes.

### Recipe 4: Materialized view with auto-refresh
```sql
CREATE MATERIALIZED VIEW user_stats AS
    SELECT user_id, COUNT(*) AS posts
      FROM posts
     GROUP BY user_id
WITH (auto_refresh = true, max_cpu_percent = 15);
```
The `WITH (...)` clause is accepted in either position — after the query as above, or in the
PostgreSQL-standard spot between the view name and `AS` — and works with `IF NOT EXISTS`. You
can also flip it later: `ALTER MATERIALIZED VIEW user_stats SET (auto_refresh = true)`.

**`auto_refresh = true` only records the opt-in; it does not start anything.** The refresh loop
is driven by the embedded library API `EmbeddedDatabase::start_auto_refresh(config)` — there is
no CLI flag, SQL statement, HTTP endpoint or config key that starts it (`[materialized_views]
auto_refresh_default` is reserved and wired to nothing). Without that call, an opted-in view
behaves exactly like a manual one: it only changes on `REFRESH MATERIALIZED VIEW`. Do not tell a
user that `WITH (auto_refresh = true)` alone will keep a view current.

Once the worker is running, opted-in views are FULL-recomputed on a time-based staleness
schedule tuned by `[materialized_views]` (`refresh_check_interval_secs`,
`default_max_cpu_percent`, `max_concurrent_refreshes`). The per-view `max_cpu_percent` above is
stored but NOT enforced — the global limit governs. (Before the fix in 4.15.0, auto-refresh
never refreshed at all, in any spelling.)

Inspect with `\dmv` (REPL), `SELECT * FROM pg_matviews` (one row per materialised view, with its
`definition`; `ispopulated` is false until the first refresh), or `SELECT * FROM
pg_mv_staleness()`. No view projects the `auto_refresh` flag, so the opt-in cannot be read back
over the wire.

### Recipe 5: Triggers — they run their function

A trigger fires and runs its function, on every route (embedded `execute` and
`execute_params`, both PostgreSQL protocols, the MySQL wire, REST, `INSERT … SELECT`,
`ON CONFLICT`, `RETURNING`, procedures, foreign-key actions on a child table).

```sql
CREATE TABLE posts (id SERIAL PRIMARY KEY, title TEXT, status TEXT);
CREATE TABLE audit_log (seq SERIAL PRIMARY KEY, line TEXT);

-- AFTER row trigger: an audit row per changed row. TG_OP tells the events apart.
CREATE FUNCTION audit_posts() RETURNS TRIGGER AS $$
BEGIN
  IF TG_OP = 'DELETE' THEN
    INSERT INTO audit_log (line) VALUES ('deleted ' || OLD.id);
    RETURN OLD;
  END IF;
  INSERT INTO audit_log (line) VALUES (lower(TG_OP) || ' ' || NEW.id || ' ' || NEW.title);
  RETURN NEW;
END $$ LANGUAGE plpgsql;
CREATE TRIGGER posts_audit AFTER INSERT OR UPDATE OR DELETE ON posts
  FOR EACH ROW EXECUTE FUNCTION audit_posts();

-- BEFORE row trigger: change the row, refuse it, or skip it.
CREATE FUNCTION check_post() RETURNS TRIGGER AS $$
BEGIN
  IF NEW.title IS NULL THEN RAISE EXCEPTION 'post % needs a title', NEW.id; END IF;
  IF NEW.status = 'spam' THEN RETURN NULL; END IF;      -- the row is not written
  NEW.status := coalesce(NEW.status, 'draft');          -- what is stored
  RETURN NEW;
END $$ LANGUAGE plpgsql;
CREATE TRIGGER posts_check BEFORE INSERT OR UPDATE OF title, status ON posts
  FOR EACH ROW WHEN (NEW.status IS DISTINCT FROM 'archived') EXECUTE FUNCTION check_post();
```

What works:

- Row-level `BEFORE` / `AFTER` for `INSERT`, `UPDATE [OF cols]`, `DELETE`; statement-level
  `BEFORE` / `AFTER` for those and `TRUNCATE`; several events per trigger; `WHEN (…)`;
  literal arguments (`EXECUTE FUNCTION f('a', 1)` → `TG_ARGV[0]`, `TG_NARGS`). Triggers of
  one kind fire in name order. `AFTER` row triggers run when all rows of the statement are
  in place, then the `AFTER` statement triggers.
- In the function: `NEW.col`, `OLD.col`, `NEW.col := expr` (kept from a `BEFORE` row
  trigger), `TG_OP`, `TG_NAME`, `TG_WHEN`, `TG_LEVEL`, `TG_TABLE_NAME`, `TG_TABLE_SCHEMA`,
  `TG_NARGS`, `TG_ARGV[n]`, `IF` / loops / `SELECT … INTO`, and any SQL statement.
- Return value: `BEFORE` row + `RETURN NULL` skips the row (it is not counted and has no
  `RETURNING` row); `RETURN NEW` stores `NEW` as the function left it; an `AFTER` trigger's
  return value is ignored; ending without `RETURN` is an error.
- `RAISE EXCEPTION 'text %', value` (optionally `RAISE EXCEPTION SQLSTATE '23514' '…'`)
  fails the statement with `P0001` or that SQLSTATE; nothing of the statement stays,
  including what the trigger functions wrote. `RAISE NOTICE` / `WARNING` reach a PostgreSQL
  client as notices.
- The function's SQL runs in the firing statement's transaction (commits and rolls back
  with it, also to a savepoint) and fires the triggers of the tables it writes to. A chain
  deeper than 64 levels is stopped with SQLSTATE `54001`.
- Managing them: `CREATE OR REPLACE TRIGGER`, `DROP TRIGGER [IF EXISTS] name [ON table]`,
  `ALTER TABLE t ENABLE | DISABLE TRIGGER name | ALL | USER`,
  `ALTER TRIGGER name ON t RENAME TO new_name`. `CREATE OR REPLACE FUNCTION` changes what
  an existing trigger does at once. `DROP FUNCTION` of a function a trigger runs is refused
  (`2BP01`) unless `CASCADE`. `CREATE TRIGGER` naming a missing function is refused.
- Durable: definition, function, arguments, `WHEN`, column list and enabled state survive a
  restart and follow `ALTER TABLE … RENAME` and `DROP TABLE`.
- Listing: `SELECT * FROM information_schema.triggers` (a row per trigger and event) and
  `SELECT tgname, tgrelname, tgfname, tgenabled FROM pg_trigger`.
- MySQL and SQLite forms run on the same machinery:

```sql
-- MySQL
CREATE TRIGGER posts_bi BEFORE INSERT ON posts FOR EACH ROW SET NEW.status = 'draft';
CREATE TRIGGER posts_bu BEFORE UPDATE ON posts FOR EACH ROW BEGIN
  IF NEW.title = '' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'empty title'; END IF;
  INSERT INTO audit_log (line) VALUES (OLD.title);
END;
-- SQLite
CREATE TRIGGER IF NOT EXISTS posts_guard BEFORE DELETE ON posts WHEN OLD.status = 'locked'
BEGIN SELECT RAISE(ABORT, 'locked posts stay'); END;
DROP TRIGGER posts_guard;            -- no ON <table> needed
```

Limits to know before proposing one:

- Refused at `CREATE TRIGGER` with `0A000` (never accepted and left idle): `INSTEAD OF`
  triggers on views, `CONSTRAINT` / `DEFERRABLE` triggers, `REFERENCING` transition tables,
  a trigger function not written in `plpgsql`, and in inline bodies `DECLARE`, loops, `CASE`
  statements, `CALL`, `@user` variables, `SET` of anything but `NEW.col`,
  `RAISE(ROLLBACK | FAIL, …)`, `FOLLOWS` / `PRECEDES`, `CREATE TEMP TRIGGER`.
- Local variables in a trigger function follow the procedure rule: declare them, read them
  as `$name` (`SELECT count(*) INTO n FROM t; … VALUES ($n)`). `NEW.col`, `OLD.col` and the
  `TG_` names are written bare.
- In a `BEFORE INSERT` trigger a generated key (`SERIAL`) the statement did not supply is
  still `NULL`; an `AFTER` trigger sees the stored key.
- A foreign-key action fires the child table's row triggers, not its statement triggers.
- A table with a trigger does not use the single-row fast paths or the bulk `COPY` path;
  expect ordinary statement speed on such a table. Tables without a trigger are unaffected.
- A dump (SQL text and binary) carries the triggers, the functions they run and their
  enabled state, and restores them after the rows: restored rows do not fire them. Listed as
  not carried: a trigger whose function is declared with parameters or is not PL/pgSQL, and
  a trigger from before 5.0 that was not converted (next point). A dump for PostgreSQL lists
  inline MySQL/SQLite bodies instead of writing them. A binary dump of a database with
  triggers is not readable by a build before 5.0 (it refuses the file).
- A trigger created by a build before 5.0 has no function recorded. When the database is
  opened, a `BEFORE INSERT` row trigger (that event only, no `WHEN`) whose stored row rewrite
  is what exactly one function of the database does is converted: it runs that function from
  then on. Every other such trigger keeps its old behaviour exactly (the row rewrite still
  applies; a trigger without one does not fire). The server names both kinds in a warning at
  open. `CREATE OR REPLACE TRIGGER … EXECUTE FUNCTION …` makes any of them run.
- `CREATE TRIGGER "Name"` stores the name without its quotes (it used to keep them).

### Recipe 6: User-defined functions — scalar calls work

**A `CREATE FUNCTION` is a usable solution for SCALAR logic**, on every client path, and
the definition survives a restart. It is NOT usable as a set-returning function, is not
overloadable, and is invisible to catalog introspection — the exact boundaries are below.

```sql
CREATE FUNCTION dbl(x INTEGER) RETURNS INTEGER
    AS $$ SELECT $1 * 2 $$ LANGUAGE sql;

SELECT dbl(21);                            -- 42
SELECT public.dbl(21);                     -- 42
SELECT id, dbl(id) FROM posts;             -- evaluated per row
SELECT id FROM posts WHERE dbl(id) = 2;    -- filters
-- identical through bound parameters:
execute_params("SELECT dbl($1)", [21])     -- 42
```

**IN A `LANGUAGE sql` BODY THE `$` SIGIL IS MANDATORY.** Reference a parameter as `$1` or
`$name`. A bare `x` is a COLUMN reference there and fails with
`Column 'x' not found in schema`, so `LANGUAGE sql AS $$ SELECT x * 2 $$` does NOT work;
write `$$ SELECT $1 * 2 $$`.

**A `LANGUAGE plpgsql` body is written the PostgreSQL way (5.0).** Parameters and variables
are bare names, bound as parameters of each statement (never written into its text). A name
that is both a variable and a column of a table the statement reads is refused with `42702`
(ambiguous): write `table.column`, or `function_name.variable` / `block_label.variable`.
The `$name` / `$1` spelling keeps working. Supported: `DECLARE` with defaults, `:=`,
`IF` / `CASE` / loops, `r RECORD` / `%ROWTYPE` / `%TYPE`, `SELECT … INTO [STRICT]`,
`RETURNING … INTO`, `PERFORM`, `FOUND`, `GET DIAGNOSTICS n = ROW_COUNT`, `RAISE` (its
SQLSTATE, DETAIL and HINT reach the client), `EXCEPTION WHEN …` blocks (the block is undone
when it catches), `EXECUTE … [INTO] [USING]`, and cursor variables (`OPEN`,
`FETCH … INTO`, `MOVE`, `CLOSE`, `FOR r IN cursor LOOP`):

```sql
CREATE FUNCTION post_count(uid INTEGER) RETURNS INTEGER AS $$
DECLARE cnt INTEGER;
BEGIN
    SELECT COUNT(*) INTO cnt FROM posts WHERE author_id = uid;
    RETURN cnt;
END;
$$ LANGUAGE plpgsql;

SELECT post_count(7);                      -- 2
```

**Refused inside a FUNCTION body, loudly:** `RETURN NEXT` / `RETURN QUERY` (set-returning
functions), `CALL` and `PRINT` produce an error naming the construct.

**Recursion** is bounded by `[session] udf_max_call_depth` in `config.toml` (default 32);
a self-recursive body fails with an explicit depth-limit error.

**One transaction limitation.** On the **embedded API and the REPL**, calling a function
inside an explicit `BEGIN` is refused with an error — the body re-enters the executor and
would deadlock on the global, non-reentrant transaction lock. A `BEGIN` over the PG or
MySQL wire is a per-session transaction and is unaffected. As with `CALL`, the body does
not join the caller's transaction.

**What still does NOT work:**

```sql
SELECT * FROM dbl(21);                     -- ERROR: Table 'dbl' does not exist
                                           --   (no set-returning functions; RETURNS TABLE(...)
                                           --    parses but its column list is discarded)
CALL dbl(21);                              -- ERROR: Procedure 'dbl' does not exist
                                           --   (functions and procedures are separate namespaces)
PERFORM dbl(21);                           -- ERROR: SQL parse error (PERFORM is not a statement)
SELECT reporting.dbl(21);                  -- ERROR: Unknown scalar function (only `public.` qualifies)

CREATE FUNCTION f(a INT) …;                -- OK
CREATE FUNCTION f(a TEXT, b TEXT) …;       -- ERROR: Function 'f' already exists (no overloading —
                                           --   the registry keys on the name alone)

CREATE FUNCTION g(x INT) RETURNS INT RETURN x * 2;   -- registers, but the stored body is the
                                                     -- literal text `RETURN x * 2`, which is not
                                                     -- SQL: calling it errors. Use the AS $$…$$ form.
```

**Introspection through `pg_proc` only.** `pg_proc` lists a registered function or procedure
(name, schema, language, argument and return types, body). `information_schema.routines` and
`information_schema.parameters` still return zero rows, so an ORM that probes only those does
not see it. `POST /rest/v1/rpc/<fn>` is still HTTP 501.

#### Procedures DO work — in either language

Unlike functions, `CREATE PROCEDURE` + `CALL` genuinely executes, **and its arguments do
bind** — in both `LANGUAGE sql` and `LANGUAGE plpgsql` bodies. Syntax
is Nano's own parser (`src/sql/parser.rs:1789`):
`CREATE [OR REPLACE] PROCEDURE name(params) LANGUAGE lang AS $$body$$`.

> **How a body names its parameters.** A `LANGUAGE plpgsql` body writes parameters and
> `DECLARE`d variables by their bare names, as PostgreSQL does (see above: bound as
> parameters, `42702` when a name is also a column of the statement's tables). A
> `LANGUAGE sql` body must use the `$` sigil, by name (`$p_id`) or positionally (`$1`); a
> bare name there is a column reference. The `$` spelling also keeps working in PL/pgSQL.

> **Fixed since 4.11.0 — which client you use mattered, and it does not any more.** Nano
> has two DML executor families. `db.execute()` — psql simple-query, the whole MySQL wire,
> the REPL, the embedded API — had a real `CALL` handler. `db.execute_params()` — the
> PostgreSQL **extended** protocol (psycopg with server-side bind, JDBC, sqlx, Drizzle,
> node-postgres) and every REST/BaaS write — did not: `CALL p()` returned success with `1`
> row affected, **never ran the body**, and "succeeded" for a procedure that did not exist.
> Both now share one implementation, and `CALL` reports **0** rows affected on both. If you
> are auditing an existing deployment, procedures invoked from an extended-protocol driver
> or `/rest/v1` before this fix did not run.

> **Limitation — `CALL` inside an explicit `BEGIN`, embedded API and REPL only.** A
> procedure body runs by re-entering the executor, which re-takes the process-wide
> transaction lock; that lock is not reentrant, so `db.execute("BEGIN")` then `CALL p()`
> used to hang the calling thread. It is now refused with an error naming the procedure and
> saying the body did not run. Issue the `CALL` outside the transaction, or inline the body.
> A `BEGIN` over the PG or MySQL **wire** is a per-session transaction and is unaffected.
> Related, and long-standing: a procedure body does **not** join its caller's transaction —
> its writes autocommit and survive a `ROLLBACK` of the enclosing transaction
> (`docs/plans/ROADMAP_V5.md` §2.11).

The working recipe:

```sql
CREATE TABLE audit_log (id INTEGER, op TEXT);

-- By name. Both parameters bind.
CREATE PROCEDURE log_named(p_id INTEGER, p_op TEXT) LANGUAGE sql
    AS $$INSERT INTO audit_log VALUES ($p_id, $p_op)$$;
CALL log_named(42, 'hello');    -- OK → row (42, 'hello') is inserted

-- Positionally. Same result.
CREATE PROCEDURE log_pos(p_id INTEGER, p_op TEXT) LANGUAGE sql
    AS $$INSERT INTO audit_log VALUES ($1, $2)$$;
CALL log_pos(7, 'seven');       -- OK → row (7, 'seven') is inserted

-- LANGUAGE plpgsql: bare names (the `$p_id` spelling works too).
CREATE PROCEDURE log_pg(p_id INTEGER, p_op TEXT) LANGUAGE plpgsql
    AS $$BEGIN INSERT INTO audit_log VALUES (p_id, p_op); END$$;
CALL log_pg(7, 'seven');        -- OK → row (7, 'seven') is inserted
```

A zero-parameter body works too (`CREATE PROCEDURE touch() LANGUAGE sql AS $$INSERT INTO
audit_log VALUES (0, 'touch')$$;` → `CALL touch();`), and a body that simply never mentions
its parameter succeeds while discarding the argument — silently, with no warning.

Substitution of the `$` spelling is **literal-aware**: a `$`-token inside a `'string literal'`, an `E'…'`
escape string, a `"quoted identifier"`, a `--` or `/* … */` comment, or a `$tag$ … $tag$`
block is data, not a placeholder. Names use longest-match, so `$p` never captures the
prefix of `$p_id` and `$1` never captures the prefix of `$10`, in any declaration order.
Substituted values are never re-scanned, so argument data cannot influence how another
placeholder is interpolated.

What fails:

```sql
-- A bare name does not work in a LANGUAGE sql body. The `$` is required there.
CREATE PROCEDURE bad1(n INTEGER) LANGUAGE sql
    AS $$INSERT INTO audit_log VALUES (n, 'x')$$;
CALL bad1(7);                   -- ERROR: Column 'n' not found in schema

-- In PL/pgSQL, a name that is a variable AND a column of the statement's table is ambiguous.
CREATE PROCEDURE bad2(id INTEGER) LANGUAGE plpgsql
    AS $$BEGIN DELETE FROM audit_log WHERE id = 1; END$$;
CALL bad2(7);                   -- ERROR 42702: column reference "id" is ambiguous
                                --   (write audit_log.id, or bad2.id for the parameter)

-- A placeholder naming nothing is left verbatim on purpose, so typos still fail loudly.
CREATE PROCEDURE bad3(p_id INTEGER) LANGUAGE sql
    AS $$INSERT INTO audit_log VALUES ($oops, 'x')$$;
CALL bad3(7);
-- ERROR: Invalid parameter placeholder: $oops. Expected format: $1, $2, etc.
```

**Why.** Both languages go through one shared scanner, `src/sql/interpolate.rs`.
`LANGUAGE sql` calls it from `execute_sql_procedure` (`src/sql/functions.rs`) with the
declared parameters plus the call's arguments; `LANGUAGE plpgsql` calls it from
`ExecutionContext::interpolate` (`src/sql/procedural/runtime.rs`) with the procedural
variable scope plus the call's arguments, immediately before each body statement runs.
Because the scanner only matches `$`-prefixed tokens, a bare `n` survives and reaches the
planner as a column reference.

**Limitation — `:=` assignments.** The procedural expression parser does not evaluate
expressions; it stores the raw expression TEXT, so a local assigned `v := a + 1` holds the
string `a + 1` and `$v` interpolates that text quoted, not a computed value. Parameter
references are the reliable case. `EXECUTE '<dynamic sql>'` is *not* interpolated, matching
PostgreSQL.

`CALL` executes at all because `FunctionRegistry::execute_procedure` has a real call site —
unlike `execute_function`, which is why functions are dead and procedures are not. That call
site is now `EmbeddedDatabase::execute_call_plan` (`src/lib.rs`), the single implementation
both executor families dispatch to; the `sql::Executor` `Call` arm
(`src/sql/executor/mod.rs`) returns an error rather than a status message, because an
`Executor` holds no function registry and cannot run a body.

### Recipe 7: Inspect schema (three ways)
**Postgres-style (works in any client):**
```sql
SELECT table_name FROM information_schema.tables WHERE table_schema = 'public';
SELECT column_name, data_type, is_nullable
  FROM information_schema.columns
 WHERE table_name = 'posts'
 ORDER BY ordinal_position;
```
**SQLite-style (drop-in compat):**
```sql
SELECT name, sql FROM sqlite_master WHERE type='table';
PRAGMA table_info(posts);
```
**Nano REPL meta-commands:**
```
\d               -- list the tables
\dt              -- list the tables with their details
\d posts         -- describe one table (`\d "My Table"` for a name with spaces)
\dS [view]       -- list the system dictionary views, or describe one
\dmv [view]      -- list materialized views, or describe one
\indexes posts   -- the indexes of a table
```
The shell's command list (`\h`, `\h schema`) is rendered from one table in `src/repl/registry.rs`.

### Recipe 8: Drop with safety
```sql
DROP TABLE IF EXISTS posts CASCADE;        -- cascade through FKs
DROP INDEX IF EXISTS idx_posts_status;      -- 4.21.0+; never touches a same-named TABLE
-- A PRIMARY KEY / UNIQUE / FOREIGN KEY backing index is refused (2BP01) — drop the
-- constraint instead. Note a UNIQUE column `email` backs an index named `email`.
-- (Through 4.19.0 DROP INDEX was planned as DROP TABLE — `DROP INDEX IF EXISTS posts`
--  silently dropped the TABLE `posts`. Never issue it against pre-4.20 builds.)
DROP VIEW IF EXISTS user_stats;
DROP TRIGGER IF EXISTS posts_audit ON posts;   -- `ON <table>` may be left out when the name is used once
```

### Recipe 9: Partitioned tables

```sql
CREATE TABLE events (id INT NOT NULL, day DATE NOT NULL, note TEXT,
                     PRIMARY KEY (id, day)) PARTITION BY RANGE (day);
CREATE TABLE events_2024 PARTITION OF events FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');
CREATE TABLE events_rest PARTITION OF events DEFAULT;
INSERT INTO events VALUES (1, '2024-03-01', 'x');   -- stored in events_2024
SELECT * FROM events WHERE day = '2024-03-01';      -- scans events_2024 only (see EXPLAIN)
```

`RANGE`, `LIST`, `HASH` and `DEFAULT` partitions, and partitions of partitions.
Rows written through the table are routed (23514 when no partition accepts the
row), reads go through every partition, bounds are enforced on writes straight
to a partition, `ATTACH` / `DETACH PARTITION` work, and a primary key or unique
constraint must include the partition key. `CREATE INDEX` on the table indexes
every partition (index `i` is `p_i` on partition `p`), also those added later.
Not supported (0A000): expressions in the key, foreign keys to or from it,
MySQL-style partition lists. Hash partitions use
HeliosDB's own hash, so rows are in different hash partitions than in
PostgreSQL. Details, and how to convert a table from a database written before
5.0: `docs/compatibility/partitioning.md`.

## Pitfalls
- **A schema statement is ONE atomic write (4.42.0+), but not transactional.** `CREATE TABLE` (with its constraints, identity and partition link), `DROP TABLE` (with the partitions it cascades to), `RENAME TO` (with its indexes and triggers), `RENAME COLUMN`, `CREATE`/`DROP INDEX`, `ADD CONSTRAINT … UNIQUE | FOREIGN KEY`, `DROP CONSTRAINT`, `DROP NOT NULL`, views, functions, procedures, triggers, sequences, `REFRESH` and `DROP MATERIALIZED VIEW` each land in one write group: a crash, a concurrent reader, a physical standby and a branch fork see all of the statement or none of it, and a statement that fails leaves nothing behind. A new index is invisible to queries until it is complete (a reader used to get no rows from it while it was being built). `REFRESH MATERIALIZED VIEW` (plain or `CONCURRENTLY`) swaps all the rows at once: never an empty or partial view (except over a data table with an index or a column storage mode, refreshed the old way). Every `ALTER TABLE` too, all its clauses together, `ADD`/`DROP COLUMN` and `SET STORAGE` with the rows they rewrite (Recipe 2). Still several writes: `CREATE TABLE … AS`, `CREATE MATERIALIZED VIEW`, `CREATE SCHEMA` with elements (each element on its own), `DROP TABLE a, b` (each table on its own), roles and grants. A statement whose one write would be larger than a standby can receive (about 4 GiB) is refused `54000` before anything is written. `EXPLAIN ANALYZE TRUNCATE` is refused `0A000` (it ran outside the transaction, and a `ROLLBACK` did not undo it; PostgreSQL has no `EXPLAIN TRUNCATE`).
- **DDL is NOT transactional — `ROLLBACK` does not undo it.** `BEGIN; DROP TABLE orders; ROLLBACK;` destroys `orders` and its rows permanently; a `CREATE TABLE` inside a rolled-back transaction survives; only the ordinary DML in the block is undone, so a mixed block ends up half-applied. Every DDL statement writes the catalog directly instead of staging into the transaction's write set. Run schema changes outside an explicit transaction, and take a dump (`heliosdb-nano dump`) or a branch before a destructive migration — that is the only undo available. See `heliosdb-nano-transactions`.
- **`INTEGER PRIMARY KEY AUTOINCREMENT` (SQLite-ism) is accepted** — translated to `BIGSERIAL` internally. Use freely in drop-in scenarios.
- **FK violations inside a single transaction** were fixed in v3.22.1 — older versions could see phantom violations during cascading deletes.
- **`PRAGMA foreign_keys = ON;` is a no-op-with-ack** — Nano enforces FKs by default; the PRAGMA exists only for sqlite3 source compatibility.
- **HNSW indexes require explicit `dim`** in `WITH (...)`. Mismatched embedding dimensions will fail at insert time, not at index creation.
- **Triggers run, with limits** — `INSTEAD OF`, constraint/deferrable triggers and `REFERENCING` are refused at `CREATE TRIGGER`; local variables in a trigger function need the `$name` form; a table with a trigger leaves the fast paths; a trigger created before 5.0 is converted when its function can be identified and otherwise keeps its old behaviour until re-created. See Recipe 5.
- **User-defined functions are SCALAR-only; a `LANGUAGE sql` body needs the `$` sigil, a PL/pgSQL body uses bare names** — `SELECT f(x)` works in a `SELECT` list, a `WHERE` clause and through bound parameters, on the embedded API and both wires, and survives a restart. But `SELECT * FROM f()` fails as a missing table, `CALL f()` fails (`Procedure 'f' does not exist`), there is no `PERFORM`, no overloading, no non-`public` qualifier, and `information_schema.routines` stays empty (`pg_proc` and `hdb_routines` list the function). A `LANGUAGE sql` body that writes `x` instead of `$1` fails with a column error. `RETURN NEXT` / `RETURN QUERY` inside a FUNCTION body are refused with an explicit error. See Recipe 6.
- **Procedures work in either language; they name parameters differently** — in a `LANGUAGE sql` body a *bare* parameter name fails with `Column 'n' not found in schema` (use `$n` / `$1`); in a `LANGUAGE plpgsql` body the bare name is the parameter, bound as a value, and a name that is also a column of the statement's tables is `42702` ambiguous. An argument a body never mentions is silently discarded, and a `$`-token inside a string literal, comment or `$tag$…$tag$` block is data, not a placeholder. `CALL` now runs the body on every client path and reports 0 rows affected — through 4.11.0 it was a silent no-op (returning 1 row affected, and "succeeding" for a missing procedure) over the PG extended protocol and the REST layer. On the embedded API / REPL only, `CALL` inside an explicit `BEGIN` is refused with an error. See Recipe 6.
- **`information_schema.routines` and `information_schema.parameters` never report a user-defined routine** — a catalog client must read `pg_proc` or `hdb_routines`, which list every function (`prokind` `f`) and procedure (`p`) with its language, argument and return types and body. `routines` and `parameters` return zero rows over the PostgreSQL and MySQL wires, but on the embedded API / REPL / Python binding they are *unknown relations* and raise an error — they are not registered in the phase-3 view registry.
- **Materialized view auto-refresh** competes for CPU with foreground queries. Tune `max_cpu_percent`.
- **A table name cannot hold `:`** (`42602`, on `CREATE TABLE`, `RENAME TO`, `CREATE MATERIALIZED VIEW` and `CREATE SCHEMA`, since 4.42.0): a row's key ends the name with one, so `SELECT * FROM "we"` read the rows of `"we:ird"`. A store that already holds such a table keeps opening, and that table keeps that problem until it is renamed (`DROP TABLE "we"` also removes `"we:ird"`'s rows, as it always did). A restore of a dump of one stops at that table with an error, with the tables before it already restored.

## See also
- `heliosdb-nano-query` — DML against the schema you defined.
- `heliosdb-nano-vector` — full HNSW + similarity workflow.
- `heliosdb-nano-migrate` — sqlite3 / PG / MySQL DDL compatibility notes.
- `docs/compatibility/sqlite.md` — SQLite-ism support matrix.
- `docs/compatibility/plpgsql.md` — `DO`-block support, plus the `CREATE FUNCTION` / `CREATE PROCEDURE` limits behind Recipe 6.
- `docs/compatibility/information_schema.md` — which `information_schema` views return data and which are always empty (`routines`, `parameters`).
