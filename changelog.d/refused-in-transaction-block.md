### Fixed
- A statement that may not run in a transaction block (`VACUUM`, `CREATE DATABASE`, `ALTER TABLE … DETACH PARTITION … CONCURRENTLY`) fails the transaction it was sent in, as in PostgreSQL. Before, embedded `execute` refused the statement and the transaction went on.
- A procedure or `DO` block that has already committed is not run again after a serialization conflict; the client gets the error (40001). Before, its committed work could be done twice.
