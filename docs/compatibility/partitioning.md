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
  volatile functions refused with 42P17), explicit collations
  (`COLLATE "C"`, ICU collations), or `text_pattern_ops`.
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
- **Lifecycle & tiered quantization.** `LIFECYCLE (HOT '7 days' PRECISION F32, WARM '30 days' PRECISION PQ_I8, COLD '90 days' SMFI_ONLY, EXPIRE '180 days')`
  attaches a durable policy (`meta:partlife:`) to a partitioned parent, evaluated
  on demand via `ALTER TABLE t RUN PARTITION LIFECYCLE [AS OF '<ts>']` or
  adjusted per partition via `ALTER TABLE p SET PARTITION TIER HOT|WARM|COLD [PRECISION …]`.
  `WARM` rebuilds HNSW indexes with quantized precision (`PQ_I8`, `I8`, `F16`),
  `COLD` (`SMFI_ONLY`) unloads the live HNSW graph while preserving rows and
  SQL/exact vector scans, and `EXPIRE` drops the partition in O(1). Manage
  policies with `SET`/`DROP PARTITION LIFECYCLE` and inspect live state and RAM
  usage in `hdb_partition_tiers`.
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
  `FINALIZE` are refused inside transaction blocks (25001), and re-attaching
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
  otherwise). `ALTER TABLE` on the partitioned table (`ADD` / `DROP` / `RENAME
  COLUMN`, `SET` / `DROP NOT NULL`, `ADD` / `DROP CONSTRAINT`) is applied to
  every partition.
- **Indexes.** `CREATE INDEX` (and `CREATE UNIQUE INDEX`) on the partitioned
  table creates the index on every partition, at every level, atomically with
  the parent definition, and partitions created or attached later get it too.
  The index of partition `p` for index `i` is initially named `p_i` and linked
  to its parent index via catalog metadata (`meta:partidx:`), so
  `ALTER INDEX … RENAME TO` and `ALTER INDEX … ATTACH PARTITION` keep the
  hierarchy consistent across partition renames and `DETACH`/`DROP INDEX`.
  A unique index must include every partition key column (0A000 otherwise); each
  partition enforces it. Direct `DROP INDEX` of an inherited child partition
  index is refused with SQLSTATE 2BP01; `DROP INDEX i` on the parent drops its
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
  routing so mutations to the partition key choose the destination partition.
  `DETACH PARTITION` removes inherited triggers from the detached child, direct
  `DROP TRIGGER` on an inherited child trigger is refused (2BP01), and dropping
  the trigger on the parent cascades atomically.
- **Row-level security.** Policies on the partitioned table apply to both reads
  and writes (`INSERT`, `UPDATE`, `DELETE`) through the parent, ignoring child
  policies on that statement (including two-phase `UPDATE USING` / `WITH CHECK`
  across cross-partition row moves). Statements targeting a partition directly
  apply that partition's own policies only.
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
  for each partition, which PostgreSQL reads too.

## Differences from PostgreSQL

- **Hash mode (`partition_hash_mode`).** Newly created `HASH`-partitioned
  tables default to `helios_v1` (XXH64 seed 0, preserving full backward
  compatibility with existing V1 databases). For byte-for-byte PostgreSQL 18
  partition placement, run `SET partition_hash_mode = 'postgres'` before
  creating the table (uses PG 18 Jenkins lookup3 extended hashes with seed
  `0x7A5B22367996DCFD` and `hash_combine64`, verified against live PG 18.4).
  `satisfies_hash_partition()` honors the table's persisted mode.
- **Not supported, refused with 0A000:** `PRIMARY KEY` or `UNIQUE` constraints
  on tables partitioned by an expression key; `CREATE INDEX` / `DROP INDEX` on
  non-main branches (engine-wide branch invariant).
- **`MERGE BRANCH`** copies a branch's rows and replays its partition topology
  idempotently. If both the source branch and target mutated the same parent's
  partition topology since fork, merge fails with 55000. When a partition added
  on the target claims a row the branch put in `DEFAULT` (or a partition added
  on the branch claims a row the target put in `DEFAULT`), merge fails with
  23514 before writing anything; move or delete the offending row and merge
  again.
- **`AS OF`** through a partitioned table reads the partitions the table has
  now, each as it was at the given time. A partition detached or dropped
  since then is not read through the table; read a detached partition by its
  own name to see its past rows.
- **REST.** The REST insert route goes through the same routing and bound
  checks as `INSERT`; it does not return row ids for a partitioned table or a
  partition (a request with `return_ids` is refused).
- An `UPDATE` that changes the partition key always stores the row again
  (delete and insert), also when it stays in its partition.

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
  partition, and run it again). It returns the number of rows moved. The log
  names the tables that still hold rows of their own at every open.

## The `storage.partition_policy` setting

Deprecated, without effect. It chose between a warning and a refusal while
partitioning was schema only. The key is still read (with a warning in the
log) so that existing configuration files keep loading; remove it.
