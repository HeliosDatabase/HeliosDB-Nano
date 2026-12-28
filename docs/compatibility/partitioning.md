# Partitioning

HeliosDB Nano implements PostgreSQL's declarative partitioning on one node: a
partitioned table holds no rows of its own, every row is stored in the
partition its key belongs to, reading the table reads its partitions, and a
partition never holds a row outside its bound.

## What works

```sql
CREATE TABLE events (id INT NOT NULL, day DATE NOT NULL, note TEXT,
                     PRIMARY KEY (id, day)) PARTITION BY RANGE (day);
CREATE TABLE events_2024 PARTITION OF events FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');
CREATE TABLE events_rest PARTITION OF events DEFAULT;

INSERT INTO events VALUES (1, '2024-03-01', 'routed to events_2024');
SELECT * FROM events WHERE day = '2024-03-01';      -- scans events_2024 only
UPDATE events SET day = '2030-01-01' WHERE id = 1;  -- moves the row to events_rest
```

- **Strategies & keys.** `RANGE` (lower bound inclusive, upper exclusive,
  `MINVALUE` and `MAXVALUE`, several key columns compared as a tuple), `LIST`
  (a list may contain `NULL`), `HASH` (`MODULUS`, `REMAINDER`), and one
  `DEFAULT` partition. A partition can itself be partitioned
  (`… PARTITION OF p FOR VALUES … PARTITION BY …`). Keys may be plain columns,
  immutable expressions (e.g. `lower(email)`, `(a + b)`, `extract(year FROM ts)`;
  volatile and user-defined functions refused with 42P17), explicit collations
  (`COLLATE "C"`, ICU collations), or `text_pattern_ops`. With an ICU collation
  only equality, `IN` and `IS NULL` prune partitions: conditions compare text byte
  by byte, in another order than the bounds.
- **Hidden transforms.** `PARTITION BY RANGE (day(ts))`, also `hour(ts)`,
  `month(ts)`, `year(ts)`, `truncate(k, N)` and `bucket(k, N)`. Conditions on the
  column itself choose the partitions: `WHERE ts >= '2026-05-01'` needs no rewriting.
  - `day` and `month` give a date (`month` the first of the month), `hour` a
    timestamp, `year` a number. Days and hours are UTC. `hour` takes timestamps, the
    others dates too.
  - `truncate(k, N)` gives the largest multiple of N that is not above an integer
    `k`, or the first N characters of a text. `bucket(k, N)` gives a number from 0 to
    N - 1 by the hash of the value (see below), for integers, numeric, text, varchar,
    bytea, date, time, timestamps and uuid.
  - `bucket` helps `=` and `IN` only. `ts > now() - interval '1 day'` reads all
    partitions: pass the time as a parameter.
  - The conditions of a query name the column. `WHERE day(ts) = 5` is the function
    `day` of a query, the day of the month, and reads all partitions.
  - To divide by tenant and time, write `RANGE (day(ts), bucket(tenant, 16))` rather
    than `(tenant, day(ts))`: a period of time then reads its own partitions only.
  - A primary key need not contain the column: `id BIGINT PRIMARY KEY` is unique over
    all partitions, and over the rows the table itself still holds before
    `REDISTRIBUTE`. Each `INSERT` then asks every partition for the key. On a branch,
    a table whose partitions share a key in this way gets no new partitions (0A000).
  - `LIFECYCLE` is refused (0A000) when the key begins with `year`, `truncate` or
    `bucket`: their bounds are no times. With `month` a partition ages from the end of
    its last month, also when its bound lies within the month.
  - A name counts as a transform when it is written without quotes and schema, its
    first argument is a column and N is a whole number. A function of your own with
    the same name is not used in the key.
  - In the MySQL form `DAY()`, `MONTH()` and `HOUR()` keep their MySQL meaning, the
    day of the month and so on, and `TRUNCATE` is refused. The MySQL form is a
    partition list in the statement, a MySQL connection, or `SET sql_dialect =
    'mysql'`.
- **MySQL inline syntax.** `CREATE TABLE … PARTITION BY RANGE|RANGE COLUMNS|LIST|HASH|KEY (…) (PARTITION … VALUES LESS THAN (…) | VALUES IN (…))`,
  `PARTITIONS N`, and `SUBPARTITION BY HASH|KEY (…) SUBPARTITIONS M` are
  accepted and materialized atomically (duplicate names refused with 42P07).
  `ALTER TABLE t PARTITION BY … (PARTITION …)` converts and redistributes an
  existing table.
- **`AUTO LIST` & `INTERVAL` partitioning.** `PARTITION BY LIST (col) AUTOMATIC`
  (alias `PARTITION BY AUTO LIST (col)`) and `PARTITION BY RANGE (col) INTERVAL ('1 day' | '1 month' | <n>)`
  auto-create missing child partitions atomically on first `INSERT` (including
  multi-row inserts, `INSERT … SELECT`, explicit `BEGIN … COMMIT` blocks,
  cross-partition `UPDATE`, and non-main branches) with full index, constraint,
  and trigger inheritance.
  Making one waits, within `lock_timeout` and `statement_timeout`, for the open
  transactions that wrote the table; rows for partitions that are there do not
  wait for each other. When two statements that already hold the table both need a
  new partition, one lets go and runs again. A statement that cannot run again (in
  a transaction block or a string of several statements, `COPY`, one that called
  `nextval()` or a trigger function) fails with 55P03 or 40001 instead: retry it,
  or make the partitions beforehand with `CREATE TABLE … PARTITION OF`.
- **Lifecycle & tiered quantization.** `LIFECYCLE (HOT '7 days' PRECISION F32, WARM '30 days' PRECISION PQ_I8, COLD '90 days' SMFI_ONLY, EXPIRE '180 days')`
  attaches a durable policy (`meta:partlife:`) to a partitioned parent, evaluated
  on demand via `ALTER TABLE t RUN PARTITION LIFECYCLE [AS OF '<ts>']` or
  adjusted per partition via `ALTER TABLE p SET PARTITION TIER HOT|WARM|COLD [PRECISION …]`.
  `WARM` rebuilds HNSW indexes with quantized precision (`PQ_I8`, `I8`, `F16`),
  `COLD` (`SMFI_ONLY`) unloads the live HNSW graph while preserving rows and
  SQL/exact vector scans, and `EXPIRE` drops the partition in O(1). Manage
  policies with `SET`/`DROP PARTITION LIFECYCLE` and inspect live state and RAM
  usage in `hdb_partition_tiers`.
- **`PARTITION BY VECTOR (emb USING cosine|l2|ip [, CLUSTERS n]) [WITH (…)]`**
  keeps rows with near vectors together, so that a nearest-neighbour search reads
  a few clusters instead of the table. It is also available below another key:
  `PARTITION BY LIST (tenant_id) AUTOMATIC SUBPARTITION BY VECTOR (…)`.
  - The table creates its partitions, one per cluster, and learns the centroids
    from the first rows it gets. `ALTER TABLE t TRAIN VECTOR CENTROIDS` learns them
    again from all rows and moves the rows that belong elsewhere: run it after a
    bulk load. Learning them for the first time is spread over as many `INSERT`s as
    it needs, whatever their `statement_timeout`.
  - `ORDER BY emb <=> q LIMIT k` reads the `nprobe_default` nearest clusters (2 if
    not set), and more while they give fewer than `k` rows. `SET
    helios.vector_nprobe = n` overrides the number for the session, 0 restores it.
    The answer is approximate, like that of any vector index: a higher number finds
    more of the true neighbours. Without `LIMIT` every row is returned. With it, a row
    whose vector is NULL is left out, as on any table, unless the query sorts by a
    name it gave the distance (`SELECT emb <=> q AS d … ORDER BY d LIMIT k`).
    `boundary_replication = 1` reads one cluster more; rows are never stored twice.
  - A cluster with more than `auto_split_rows` rows is divided in two while
    `INSERT`s into the table go on: other clusters are not touched. `ALTER TABLE t
    SPLIT VECTOR PARTITION p` does so at once. Neither it nor `TRAIN` runs in a
    transaction block.
  - Each cluster has its own indexes. A `PRIMARY KEY` or `UNIQUE` key need not
    contain the vector and holds for the whole table.
  - Rows are inserted and updated through the table, not by the name of a cluster.
    `hdb_vector_partitions` lists the clusters with their row counts; `settled` is
    false while rows of a divided cluster are still being moved (they are found all
    the same).
  - A row the table moves to another cluster counts as changed: a `REPEATABLE READ`
    or `SERIALIZABLE` transaction that writes it afterwards fails with 40001, and is
    to be repeated, as after a change by another user.
- **`PARTITION BY HILBERT (c1, c2 [, c3 [, c4]])`** and **`PARTITION BY ZORDER (c1, c2 [, c3 [, c4]])`** keep
  rows with nearby values across two to four columns together, so range predicates (`=`, `<`, `<=`, `>`, `>=`,
  `BETWEEN`, `IN (...)`) on any subset of those columns prune to the partitions whose zones intersect the box.
  - Partitions are created automatically as rows arrive (`WITH (auto_split_rows = n)`, default `100000`, minimum
    `4`), splitting busy partitions lazily without blocking writes to other clusters.
  - Each partition holds its own indexes; a `PRIMARY KEY` or `UNIQUE` key on any columns holds across the table and
    probes only the row's cluster (plus unsettled clusters while moves are in flight).
  - `ALTER TABLE t REBALANCE PARTITIONS` runs outside a transaction block to re-cut from a table sample and move rows
    while readers and writers continue. It cannot run on a non-main branch (0A000); on `main` while open branches
    exist, it emits a `NOTICE` and proceeds. If `t` still holds unrouted rows after `ALTER TABLE t PARTITION BY …`,
    `REBALANCE PARTITIONS` is refused (55000) until `ALTER TABLE t REDISTRIBUTE` moves them into partitions. Detaching
    any non-last partition is refused (0A000); dropping a non-last partition folds its range into a neighbour, while
    detaching or dropping the last partition is refused (42809).
  - `hdb_curve_partitions` lists each cluster, row count, settle status, and (for the table owner or a superuser) its
    axis zones.
- **`PARTITION BY COMMUNITY (entity_id USING edges [(from, to [, weight])] [, PARTITIONS n])`** keeps rows of entities
  that are linked in a graph together, so that queries by `entity_id = …` or `IN (…)` along the graph read few
  partitions. The table makes its `n` partitions (8 if not set, `2..=1024`). Until the first
  `ALTER TABLE t REBALANCE PARTITIONS USING LEIDEN` (or `LABEL_PROPAGATION`: faster, coarser) rows are placed by hash.
  - `REBALANCE PARTITIONS` reads the edges, finds communities and moves rows while other sessions read and write. It
    returns when done, can be cancelled, and runs outside a transaction block. It sweeps any unrouted rows from
    `ALTER TABLE t PARTITION BY …` automatically, whereas direct `ALTER TABLE t REDISTRIBUTE` is refused (55000).
    Run it from a scheduler after the graph has changed; it does not run by itself. After a crash or cancel queries
    stay correct and read more partitions until it, or later `INSERT`s, finish.
  - New entities are placed by hash until the next run. Partitions are kept near equal size; rows of one entity stay
    together.
  - It holds the edges in memory, at most `helios.rebalance_memory_mb` (default 1024, minimum 16), and refuses with
    SQLSTATE `54000` beyond that.
  - Joins and `IN (SELECT …)` read all partitions. `hdb_community_rebalance` shows progress and the share of cut edges;
    `hdb_community_partitions` lists the partitions, mapped entity counts, row counts, and settle status.
  - The edges table can be changed and renamed, not dropped before `t`. Branches read all partitions and merge as usual;
    `REBALANCE PARTITIONS` cannot run on a non-main branch (0A000).
- **`PARTITION BY REFERENCE (fk)`** stores the rows of a table next to the rows
  they reference, without a copy of the partition key: `CREATE TABLE chunks (…,
  CONSTRAINT fk FOREIGN KEY (doc_id) REFERENCES docs(id)) PARTITION BY REFERENCE
  (fk)`.
  - `docs` must be partitioned by RANGE, LIST, HASH or REFERENCE. Each of its
    partitions gets a mirror in `chunks` that is created, truncated, detached and
    dropped with it. Dropping a partition of `docs` drops its chunks.
  - A row of `docs` that changes its partition takes its rows in `chunks` along, in
    the same transaction. These rows were not changed: no trigger on `chunks` fires
    for them, and they follow whether or not the user may write to `chunks` or its
    policies show the user these rows.
  - A join on the foreign key reads only the partitions of `chunks` that match the
    remaining partitions of `docs`.
  - The foreign key must hold at all times: its columns are `NOT NULL`, and it is
    neither `DEFERRABLE` nor `NOT ENFORCED`. The referenced columns must identify
    one row. Where they are not a key of `docs`, such as `id` when the key is `(id,
    tenant_id)`, they become one: the unique index `docs_id_ref_key` is created
    and keeps `id` unique over all partitions. It stays when `chunks` is dropped,
    until it is dropped itself. Only the owner of `docs` can create a table that
    needs such an index.
  - `docs` cannot be dropped before `chunks`, not even with `CASCADE`; `DROP TABLE
    docs, chunks` drops both.
- **Key columns** of type boolean, smallint, integer, bigint, real, double
  precision, numeric, text, varchar, char, bytea, date, time, timestamp,
  timestamptz and uuid.
- **Routing.** `INSERT` into the partitioned table through every route
  (`VALUES`, `INSERT … SELECT`, `ON CONFLICT`, `RETURNING`, parameters, prepared
  statements, `COPY`, inside a transaction, and the REST insert route) stores
  each row in its partition. A
  row no partition accepts fails with SQLSTATE 23514, `no partition of relation
  "t" found for row`, with the key in the message. A statement that writes
  several partitions is all or nothing.
- **Reads.** `SELECT … FROM parent` returns the rows of every partition
  (`FROM ONLY parent` returns none: the table itself holds no rows), in
  joins, subqueries, views and materialized views, with `AS OF`, and on a
  branch.
- **UPDATE, DELETE, TRUNCATE** on the partitioned table act on its partitions.
  An `UPDATE` that changes the partition key moves the row, or fails with 23514
  and changes nothing when no partition accepts the new key.
- **Pruning.** A predicate on the partition key (`=`, `<`, `<=`, `>`, `>=`,
  `BETWEEN`, `IN`, `IS NULL`, combined with `AND`; constants or bound
  parameters) restricts the partitions that are scanned, updated or deleted
  from. `EXPLAIN` shows the partitions that will be scanned.
- **Bounds are validated and enforced.** An overlapping bound, a second
  `DEFAULT`, a remainder that is not below its modulus, an empty range or a
  bound of the wrong kind is refused (42P17). A write straight to a partition
  that does not fit its bound, at any level, fails with 23514, `new row for
  relation "p" violates partition constraint`.
- **`ATTACH PARTITION`** checks that the table has the parent's columns (same
  names, types and order) and keys, that its rows fit the bound, and that the
  `DEFAULT` partition holds no row the new partition would claim (23514).
  **`DETACH PARTITION`** turns the partition back into an ordinary table that
  keeps its rows. **`DETACH PARTITION … CONCURRENTLY`** runs PostgreSQL's
  two-phase protocol (`meta:partdetach:<child>`, `inhdetachpending = true` in
  `pg_inherits`, blocking new writes while older snapshots continue reading,
  then waiting for active snapshots before unlinking); if interrupted or timed
  out, run **`DETACH PARTITION … FINALIZE`**. Both `CONCURRENTLY` and
  `FINALIZE` are refused inside transaction blocks and routines (25001); `ATTACH`
  and plain `DETACH` run in one and keep other sessions from the tables until it
  ends. They, and `CREATE TABLE … PARTITION OF`, check and index the rows that the
  transaction itself wrote before, and an `ATTACH` or `DETACH` that fails aborts
  the transaction. These are refused after such writes (0A000), commit first: an
  `ATTACH` that has to build an index over them under a savepoint, with column
  storage, or of the kind HNSW over changed rows; `ALTER TABLE … REDISTRIBUTE` of
  the table written; and all three statements on a branch.
  `REDISTRIBUTE`, and `PARTITION BY` with a list of partitions, otherwise move the
  rows in the transaction they run in: `ROLLBACK` brings them back. Under
  `REPEATABLE READ` they fail with 40001 when the table got rows after the
  transaction's snapshot.
  `DETACH` waits for open transactions that refer to its rows, and is refused
  when such a reference is there (23503): nothing changes then. Re-attaching
  or re-detaching a pending partition is refused (55000). `DROP TABLE` of a
  partition removes it and its rows; `DROP TABLE` of the partitioned table
  drops its partitions.
- **Foreign keys.** Outbound foreign keys declared on a partitioned parent
  cascade to existing, new, and attached partitions (tracked via `meta:partfk:`)
  and detach cleanly as standalone constraints. Inbound foreign keys referencing
  a partitioned parent validate via O(1) routed ART lookups. Cross-partition
  `UPDATE` preserves foreign-key invariants across row movement.
- **Keys and defaults.** `PRIMARY KEY` and `UNIQUE` constraints, column
  defaults and `CHECK` constraints declared on the partitioned table apply to
  every partition, including those created later. As in PostgreSQL a primary
  key or unique constraint must include every partition key column (0A000
  otherwise), unless the key has a hidden transform. `ALTER TABLE` on the
  partitioned table (`ADD` / `DROP` / `RENAME COLUMN`, `ALTER COLUMN … TYPE`, `SET` /
  `DROP NOT NULL`, `ADD` / `DROP CONSTRAINT`) is applied to every partition. A column that places rows, in the
  key of the table or of a partition with partitions at any level, keeps its name
  and type: `DROP` and `RENAME COLUMN` give 0A000, `TYPE` gives 42P16.
- **Indexes.** `CREATE INDEX` (and `CREATE UNIQUE INDEX`) on the partitioned
  table creates the index on every partition, at every level, atomically with
  the parent definition, and partitions created or attached later get it too.
  The index of partition `p` for index `i` is initially named `p_i` (`p_i1`, `p_i2`
  and so on when another index or a foreign key has that name) and linked
  to its parent index via catalog metadata (`meta:partidx:`), so
  `ALTER INDEX … RENAME TO` and `ALTER INDEX … ATTACH PARTITION` keep the
  hierarchy consistent across partition renames and `DETACH`/`DROP INDEX`.
  A unique index must include every partition key column (0A000 otherwise); each
  partition enforces it. Tables partitioned by VECTOR, REFERENCE or a hidden
  transform are exempt: their partitions share the keys. Direct `DROP INDEX` of an
  inherited child partition index is refused with SQLSTATE 2BP01; `DROP INDEX i` on the parent drops its
  inherited children atomically. Ordinary and vector indexes can also be
  created on a single partition.
- **Catalogs & PG 18 helpers.** `pg_class.relkind` is `p` for a partitioned
  table and `I` for a partitioned index; `relispartition` and `relpartbound`
  describe partitions and child indexes, `pg_inherits` links both table and
  index hierarchies (including `inhdetachpending`), `pg_partitioned_table`
  populates `partattrs` (`0` for expression elements) and `partexprs`,
  `pg_get_partkeydef()` gives the key, and `pg_partition_tree()`,
  `pg_partition_ancestors()`, `pg_partition_root()`,
  `pg_get_partition_constraintdef()`, and `satisfies_hash_partition()` report
  the hierarchy, constraints, and hash membership. `psql`'s `\d` shows the
  partition key, the partitions and their bounds.
- **Branch partition DDL & `MERGE BRANCH`.** `CREATE TABLE … PARTITION BY`,
  `CREATE TABLE … PARTITION OF`, MySQL inline partition syntax, `ATTACH` /
  `DETACH PARTITION`, `DROP TABLE`, and `ALTER TABLE … ADD COLUMN` cascade all
  run isolated on non-main branches via `bmeta:{level}:part*` overlay keys
  (leaving `main` untouched). `MERGE BRANCH` replays branch partition topology
  idempotently onto `main` or another branch, refuses divergent topology edits
  with 55000, and checks target `DEFAULT` partitions and source rows against
  the post-merge topology (23514). Note: `CREATE INDEX` / `DROP INDEX` remains
  main-only on branches, while `PRIMARY KEY` and `UNIQUE` constraints inherit
  onto branch partitions and are enforced by `BranchView`.
- **Triggers.** `FOR EACH STATEMENT` triggers on a partitioned parent (including
  `REFERENCING OLD TABLE`/`NEW TABLE` transition tables) fire once per
  statement across all affected partitions. `FOR EACH ROW` triggers on a
  partitioned parent cascade to existing, new, and attached partitions (tracked
  via `meta:parttrig:`). `BEFORE INSERT FOR EACH ROW` triggers execute before
  routing so mutations to the partition key choose the destination partition, and
  `BEFORE UPDATE FOR EACH ROW` triggers before the row is moved: what they return
  decides where it goes.
  `DETACH PARTITION` removes inherited triggers from the detached child, direct
  `DROP TRIGGER` on an inherited child trigger is refused (2BP01), and dropping
  the trigger on the parent cascades atomically.
- **Rules.** The rules of a partition are for statements that name it. They do not
  apply to rows that come through the partitioned table, as in PostgreSQL.
- **Row-level security.** Policies on the partitioned table apply to both reads
  and writes (`INSERT`, `UPDATE`, `DELETE`) through the parent, ignoring child
  policies on that statement (including two-phase `UPDATE USING` / `WITH CHECK`
  across cross-partition row moves). Statements targeting a partition directly
  apply that partition's own policies only.
- **Owners and privileges.** Partitions the engine creates (`AUTOMATIC`, vector
  clusters, mirrors of a `REFERENCE` table) belong to the owner of the partitioned
  table, whoever ran the statement that needed them. `TRUNCATE` needs the privilege
  on every table that it empties along, by `CASCADE` or `REFERENCE`. Trigger
  functions and other routines run with the privileges of the user who ran the
  statement, also when a foreign key's action fired them.
- **`ONLY` DML and syntax.** `SELECT … FROM ONLY t`, `JOIN ONLY t`,
  `UPDATE ONLY t`, `DELETE FROM ONLY t`, `ONLY (t)`, and `ONLY t *` act on the
  named table alone without descending into partitions (yielding zero rows on a
  standard partitioned table, or only own rows on a converted table).
  `TRUNCATE ONLY` of a partitioned table is refused (42809), as in PostgreSQL.
- **`ON CONFLICT DO UPDATE` row movement.** An `INSERT … ON CONFLICT DO UPDATE`
  through the partitioned parent that changes the partition key moves the row to
  its new partition atomically (respecting `WHERE`, destination partition bounds,
  destination unique constraints, parameters, and `RETURNING`). Direct writes
  to a child partition still enforce that child's bound.
- **Durability.** The partition key and the bounds are part of the catalog:
  they are written in the same write as the table, survive a restart, are on a
  physical standby, and are in dumps of both formats. An SQL dump writes
  `PARTITION BY` on the table and `ALTER TABLE … ATTACH PARTITION … FOR VALUES …`
  for each partition, which PostgreSQL reads too. A table partitioned by VECTOR,
  COMMUNITY, HILBERT, ZORDER or REFERENCE is one table with all its rows in an SQL dump:
  loading it stores them in partitions again. A dump for PostgreSQL, which has none
  of them, creates a plain table and says so in a comment, as it does for the foreign key of a
  REFERENCE table whose columns are no key there. It writes the hidden transforms as
  expressions of PostgreSQL. A table partitioned by `bucket`, or by any transform
  while it has a primary or unique key, is one plain table with all its rows there. Rows of HASH partitions are
  loaded through the partitioned table in it, because PostgreSQL's hash
  functions choose other partitions unless the table was created with
  `partition_hash_mode = 'postgres'`.

## Differences from PostgreSQL

- **Hash mode (`partition_hash_mode`).** Newly created `HASH`-partitioned
  tables default to `helios_v1` (XXH64 seed 0, preserving full backward
  compatibility with existing V1 databases). For byte-for-byte PostgreSQL 18
  partition placement, run `SET partition_hash_mode = 'postgres'` before
  creating the table (uses PG 18 Jenkins lookup3 extended hashes with seed
  `0x7A5B22367996DCFD` and `hash_combine64`, verified against live PG 18.4).
  `satisfies_hash_partition()` honors the table's persisted mode.
- **Not supported, refused with 0A000:** `MERGE INTO` a partitioned table;
  `PRIMARY KEY` or `UNIQUE` constraints
  on tables partitioned by an expression other than a hidden transform; `CREATE INDEX` / `DROP INDEX` on
  non-main branches (engine-wide branch invariant); on such a branch, creating a
  table `PARTITION BY VECTOR`, `HILBERT`, `ZORDER`, `COMMUNITY`, or `REFERENCE`,
  or changing the partitions of one or of a table it references (its rows can be
  changed there, and merged); `ALTER TABLE t REBALANCE PARTITIONS` on a `HILBERT`,
  `ZORDER`, or `COMMUNITY` table on a non-main branch (refused with 0A000); a foreign key to a single partition
  of such a table; `ALTER TABLE … PARTITION BY REFERENCE` for an existing table.
- **Foreign keys to one partition.** While a row references it, a row cannot
  leave a partition that the foreign key names instead of the partitioned table
  (23503), whatever its `ON DELETE` action.
- **`MERGE BRANCH`** copies a branch's rows and replays its partition topology
  idempotently. If both the source branch and target mutated the same parent's
  partition topology since fork, merge fails with 55000. When a partition added
  on the target claims a row the branch put in `DEFAULT` (or a partition added
  on the branch claims a row the target put in `DEFAULT`), merge fails with
  23514 before writing anything; move or delete the offending row and merge
  again. A row the branch changed whose cluster was divided on `main` since the
  fork is found by its primary or unique key; without such a key, or when the
  history back to the fork is no longer kept, the merge is refused. A row that
  went to another partition on the target because of the row it references
  (`PARTITION BY REFERENCE`) counts as changed on both sides.
- **`AS OF`** through a partitioned table reads the partitions the table has
  now, each as it was at the given time; one that did not exist then, or did
  not have the table's columns, held none of its rows. A partition detached or
  dropped since then is not read through the table; read a detached partition
  by its own name to see its past rows.
- **REST.** The REST insert route goes through the same routing and bound
  checks as `INSERT`; it does not return row ids for a partitioned table or a
  partition (a request with `return_ids` is refused).
- An `UPDATE` of the partition key changes a row in place when it stays in its
  partition. A row that goes to another partition is deleted there and inserted
  here: its `BEFORE UPDATE` triggers run first, then the `DELETE` and `INSERT`
  triggers. A statement that waited for such a row is run again as a whole; in a
  transaction block it fails with 40001, as in PostgreSQL. The same can happen
  for a row that was deleted, when another row left the partition at the same time.
  It also happens to an `UPDATE` or `DELETE` over several partitions when another
  transaction moves any row of the table to another partition while it runs, even a
  row the statement would not change: it could have missed the row. Alone, such a
  statement runs again up to 24 times.
- Foreign keys act once for all rows, and `AFTER` triggers fire, when a statement is
  done with all partitions, as in PostgreSQL. `INSERT … ON CONFLICT DO UPDATE` is the
  exception: its foreign keys act partition by partition.
- An `UPDATE` first finds the rows of all partitions, with their `BEFORE UPDATE`
  triggers. Then it fires the `BEFORE DELETE` and `BEFORE INSERT` triggers for the ones
  that leave theirs, which still read every row where it was, and only then moves them.
  If a trigger has changed or deleted a row meanwhile that leaves its partition, or that
  waits for the unique key of another row, the statement is refused (27000). PostgreSQL
  moves row by row and lets a trigger change a row that it has already moved. A
  `BEFORE INSERT` trigger that only the new partition has cannot send the row to another
  one (0A000), as in PostgreSQL.

## Scaling measurements and design departures

Measured head-to-head on `gpc001gb-wg` (`16` logical CPUs, `--release --locked`) across `P in {16, 256, 1024}`:

- **Plain `RANGE (ts)` (`16 / 256 / 1024`)**: INSERT `633.62 / 5,715.07 / 22,416.66 us` (`0.997x` vs `main` at `1,024`);
  pruned SELECT `289.50 / 690.39 / 4,024.06 us` (`explain_scanned = 1 / P`).
- **Hidden `RANGE (day(ts))` (`16 / 256 / 1024`)**: `covering_pk` INSERT `655.27 / 4,043.06 / 23,722.48 us` vs
  `non_covering_pk` `650.00 / 5,516.58 / 40,243.58 us` (`1.70x` at `1,024`); pruned SELECT
  `406.54 / 767.77 / 4,506.45 us` (`2 / P`).
- **`HILBERT` (`P_act = 26 / 512 / 1,703`)**: `narrowed_pk` INSERT `840.00 / 10,887.53 / 38,970.95 us` vs
  `shared_pk` `833.72 / 10,838.67 / 70,380.51 us` (`1.81x` slower); inbound FK `narrowed_pk`
  `306.72 / 1,341.93 / 4,493.53 us` vs `shared_pk` `292.27 / 2,351.27 / 14,002.09 us` (`3.12x` faster when
  narrowed); box SELECT pruning `4/26`, `3/512`, `2/1,703` (`253.23 / 1,426.59 / 7,659.28 us`).
- **`ZORDER` (`P_act = 19 / 512 / 1,739`)**: `narrowed_pk` INSERT `640.34 / 10,685.69 / 38,646.18 us` vs
  `shared_pk` `676.47 / 9,256.88 / 71,471.61 us` (`1.85x` slower); inbound FK `narrowed_pk`
  `240.86 / 1,450.43 / 4,449.77 us` vs `shared_pk` `270.66 / 1,862.55 / 11,330.96 us` (`2.55x` faster when
  narrowed); box SELECT pruning `4/19`, `3/512`, `3/1,739` (`218.66 / 1,708.58 / 7,948.11 us`).
- **`COMMUNITY` (`16 / 256 / 1,024`)**: `pk_narrowed` INSERT `589.00 / 5,430.49 / 23,022.49 us` (`1.02x` vs plain
  `RANGE`) vs `unique_shared_key` `644.21 / 5,545.94 / 26,630.77 us`. On a planted `64x32` graph (`2,048` nodes,
  `16,448` edges, `16` partitions), `LEIDEN` cut edges `0.9330 -> 0.0014` (`-99.85%`, `3.41s`) and hop-2 scans
  `16/16 -> 1/16` (`413.84 us` vs `714.69 us` HASH); `LABEL_PROPAGATION` cut `0.9330 -> 0.0022` (`-99.77%`, `3.54s`).

Guardrail departures (`RS-14(d)`):

- **`ProbeScope` for row-moving kinds**: unique-key and inbound-FK validation probes `home + unsettled + prev_home +
  strays` partitions instead of requiring a narrowed key or unconditional full-fanout probing.
- **Layout-derived 256-bit zone bitmaps**: `HILBERT` and `ZORDER` pruning uses 256-bit axis zone bitmaps derived
  from the curve layout rather than SMFI block-zone indexes.
- **Asynchronous `REBALANCE PARTITIONS`**: runs concurrently with active readers and writers and returns after
  completion while concurrent queries continue.
- **`DEFAULT_CURVE_AUTO_SPLIT_ROWS = 100_000`**: default automatic split threshold for `HILBERT` and `ZORDER`
  partitions (configurable via `WITH (auto_split_rows = n)`, minimum `4`).

## The hash of HASH partitions

A row goes to the partition with `partition_hash(key) % modulus = remainder`.
`partition_hash` is XXH64 (the 64-bit xxHash) with seed 0 over the canonical
byte form of the key: the encodings of the key values one after the other, in
key order. Each value is encoded as one tag byte and:

| type | tag | encoding |
|------|-----|----------|
| NULL | `00` | nothing |
| boolean | `01` | one byte, 0 or 1 |
| smallint, integer, bigint | `02` | 8 bytes, big-endian two's complement |
| real, double precision | `03` | the IEEE-754 double, big-endian; `-0` as `0`, one NaN |
| numeric | `04` | 4-byte big-endian length, then the decimal text without trailing zeros |
| text, varchar, char | `05` | 4-byte big-endian length, then UTF-8 (char without trailing spaces) |
| bytea | `06` | 4-byte big-endian length, then the bytes |
| date | `07` | 4 bytes big-endian: days, day 1 = 0001-01-01 |
| timestamp, timestamptz | `08` | 8 bytes big-endian: microseconds since 1970-01-01 UTC |
| time | `09` | 8 bytes big-endian: microseconds since midnight |
| uuid | `0a` | the 16 bytes |

Text is hashed as its stored bytes: no case folding and no collation. Every
variable-length value carries its length, so the keys `('ab', 'c')` and
`('a', 'bc')` hash differently. The function does not depend on the platform,
the build or the release; fixed vectors pin it in the test suite, among them:

| key | `partition_hash` |
|-----|------------------|
| `(1)` integer | `0x85189b32d04a4015` |
| `(42)` integer | `0xdfa29505dcc19f67` |
| `('helios')` text | `0xf73b928f8d5bf83e` |
| `(NULL)` | `0xe934a84adb052768` |
| `(1, 'a')` | `0x1ee1f53b80eb8656` |

## Databases written by a release before 5.0

Before 5.0 partitioning DDL was accepted as schema only: the "partitioned"
table was an ordinary table that held every row written to it, its
"partitions" were ordinary tables, and neither the key nor the bounds were
recorded. Such a database opens unchanged: every row is where it was and is
read as before, and the tables stay ordinary tables. The server log names them
at open. `CREATE TABLE … PARTITION OF` on such a table is refused (42809) until
its key is declared.

To turn one into a partitioned table:

```sql
ALTER TABLE events PARTITION BY RANGE (day);          -- declares the key
ALTER TABLE events ATTACH PARTITION events_2024       -- once per partition
      FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');
ALTER TABLE events REDISTRIBUTE;                      -- moves the table's own rows
```

- `ALTER TABLE t PARTITION BY …` (not a PostgreSQL statement) works on any
  ordinary table without foreign keys and triggers. From then on new rows are
  routed, and the rows the table already holds stay in it: reads, updates and
  deletes through the table include them, so nothing is hidden at any step.
- `ATTACH PARTITION` validates the rows each former "partition" holds against
  the bound it is given; a table without the parent's primary key or unique
  constraints needs them first.
- `ALTER TABLE t REDISTRIBUTE` moves the rows the table itself still holds
  into the partitions, all or none: if one row has no partition the statement
  fails with 23514 and moves nothing (add the partition, or a `DEFAULT`
  partition, and run it again). For `HILBERT` and `ZORDER`, unrouted rows must
  be moved with `ALTER TABLE t REDISTRIBUTE` before `REBALANCE PARTITIONS`
  (which refuses with 55000 while unrouted rows remain); for `COMMUNITY`,
  `REBALANCE PARTITIONS` sweeps unrouted rows automatically and direct
  `ALTER TABLE t REDISTRIBUTE` is refused (55000). It returns the number of rows moved. The log
  names the tables that still hold rows of their own at every open.

## The `storage.partition_policy` setting

Deprecated, without effect. It chose between a warning and a refusal while
partitioning was schema only. The key is still read (with a warning in the
log) so that existing configuration files keep loading; remove it.
