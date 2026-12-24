### Fixed

**`LIMIT` without `ORDER BY` reads the rows of its transaction and of `AS OF`**

`SELECT … LIMIT n` on a table without `ORDER BY` read the committed rows of now: inside a transaction it missed the rows the transaction had written, and with `AS OF` it answered from the present. It now reads the same rows as the query without `LIMIT`, still no further than it needs to. In a transaction that has changed the table, or whose snapshot is older than the last change, and with `AS OF`, the pages of `LIMIT … OFFSET …` fit together.

`SELECT DISTINCT … LIMIT n` could return fewer rows than there are, because it stopped after `n` rows were read and not after `n` different ones. `SELECT DISTINCT … OFFSET n` without a `LIMIT` failed with an internal error.

Tests: `tests/pagination_tests.rs`, `tests/in_txn_read_tests.rs`, `tests/as_of_reach_tests.rs`.
