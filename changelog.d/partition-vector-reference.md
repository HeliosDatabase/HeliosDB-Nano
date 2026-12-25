### Added

- `PARTITION BY VECTOR (emb USING cosine|l2|ip [, CLUSTERS n])` and `SUBPARTITION BY VECTOR`
  keep rows with near vectors together. A nearest-neighbour search reads the
  `helios.vector_nprobe` nearest clusters, and more until it has the rows it was asked for.
  `ALTER TABLE … TRAIN VECTOR CENTROIDS` and `… SPLIT VECTOR PARTITION`; the view
  `hdb_vector_partitions`. A short `statement_timeout` does not keep the centroids from being
  trained while the table is filled.
- `PARTITION BY REFERENCE (fk)` stores child rows in the partition of the row they refer to and
  moves them with it. Joins over that key read only the partitions they need.

### Changed

- An `UPDATE` of a partition key changes a row in place when it stays in its partition.
- A statement that waited for a row that has moved to another partition is run again; in a
  transaction block it fails with 40001, as in PostgreSQL. Before, it passed over the row without an
  error.
- Rules of a partition no longer apply to rows that come through the partitioned table.

### Fixed

- `BEFORE UPDATE` row triggers fire for an `UPDATE` that sets the partition key, and may move the
  row themselves.
- `ATTACH PARTITION` and `DETACH PARTITION` inside a transaction keep other sessions from the
  tables until it ends. `DETACH PARTITION` waits for open transactions that refer to its rows; when
  one of them commits such a reference it is refused, and with `CONCURRENTLY` it leaves nothing
  pending.
- `ALTER INDEX … RENAME` and `ALTER INDEX … ATTACH PARTITION` ask for ownership of the index.
- Users who are not superusers can create tables with MySQL's inline partitions, which belong to
  them.
- A foreign key that a partition has from its table cannot be altered on the partition alone.
- Sessions that insert new keys into an `AUTOMATIC` or `INTERVAL` table at the same time wait for
  each other. Before, one of them could be refused with 55P03 (still so in a transaction block).
- Keys of type `REAL` go by the value the column stores.
