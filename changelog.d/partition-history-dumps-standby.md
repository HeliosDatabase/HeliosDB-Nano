### Fixed

- `AS OF` reads a partitioned table as it was: a time before one of its partitions existed no
  longer fails with 42P01, and `ADD COLUMN` or `DROP COLUMN` through the partitioned table no longer
  changes the values of the past. A history written by an earlier version stays as it is.
- An SQL dump writes the indexes, triggers and foreign keys that partitions have from their table
  once, at the table, and keeps what differs in one partition: the name of an index, a disabled
  trigger. With `--dialect postgres` it loads into PostgreSQL 18, whose hash partitions hold other
  rows. It loads when another index has the name that a partition's copy of an index would get, and
  when the partition with the disabled trigger sorts before its table.
- `ADD FOREIGN KEY` of several columns to a partitioned table finds the referenced rows of its
  partitions. Before, it was refused with 23503 for every table with rows, also while an SQL dump
  was loaded.
- A statement on a physical standby reads partitions and their catalog at one point in time while
  the standby applies changes.
