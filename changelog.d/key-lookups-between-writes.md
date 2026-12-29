**Rows inserted after a `REINDEX` are found by their key again, and lookups between writes no longer read the whole table.**

What was wrong: a thread that has looked up many rows by an integer primary key keeps a map of the
keys. `REINDEX`, and `ALTER COLUMN … TYPE` on the key, put a new index in place, but the thread went
on using the map of the old one. A row inserted afterwards was missing for a `SELECT` by key on that
connection, and an `UPDATE` by key changed 0 rows, until another index was created or dropped or the
server was restarted. The map now goes out of date together with its index.

What was slow: some structures that speed up reads were rebuilt far too often, each time by reading
the whole index or the whole table.

- One `INSERT` between lookups was enough to rebuild the map of the keys at the 16th lookup after
  it, while other lookups waited. A range, Top-K or deep `OFFSET` query after a write rebuilt it at
  once. It is now rebuilt when the reads since the last write have paid for it, and other readers
  use the index meanwhile. An outdated map is freed at the next lookup.
- A lookup of a text column with more than 254 different values read the whole table from the 16th
  lookup on, every time. The same happened for a float column with a NaN, for a sort column with a
  NULL and for a column past the limit of 16 for each table. The server now remembers that such a
  column cannot be kept in memory. It tries again after about half of the rows have changed, after
  DDL, after `ANALYZE`, and as soon as the one row with the NaN or the NULL has another value or is
  gone.
- A concurrent `ORDER BY … LIMIT` range Top-K or deep `OFFSET` query running during writes could also
  pair a row's sort column from before an update with its other columns from after it, return rows
  moved out of a secondary-index range (for both cross-column and same-column `ORDER BY` Top-K), or
  read stale caches from a concurrent bulk `COPY` SST ingestion; it now fences secondary-index range
  scans, SMFI `OrderPerm` materializations, and bulk `COPY` SST ingestion and reads a consistent
  snapshot or falls back cleanly when a write overlaps.

Tests: `storage::art_index`, `storage::art_manager`, `storage::engine`, `storage::implicit_smfi`,
`storage::range_topk` (including `k3_concurrent_same_column_secondary_index_topk_never_leaks_or_tears`
and `k3_concurrent_order_perm_non_key_projection_never_tears_or_misorders`) and `storage::row_locks`
(unit tests), `tests/a3_secondary_index_lookup.rs`, `tests/reindex_domain_tablespace.rs`,
`tests/alter_column_forms.rs`.
