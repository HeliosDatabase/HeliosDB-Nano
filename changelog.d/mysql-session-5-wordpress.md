**A WordPress install runs against the MySQL listener with a password, and the statements it sends are replayed in the tests.**

The README said WordPress runs natively, and nothing in the repository ran it.
`CREATE TABLE`, `ALTER`, `DROP`, `RENAME` and `TRUNCATE` also answered with one
affected row, where MySQL says none.

Now `tests/conformance/apps/wordpress/run.sh` starts the official WordPress
image against the listener (its own account, plain TCP, the RSA public-key
exchange of `caching_sha2_password`), installs it, loads its pages and drives
it with `wp-cli`, and keeps every statement it sent and every error it got.
`corpus.sh` replays those statements against MySQL 8.4 itself and writes the
answers into `tests/fixtures/wordpress_core_queries.sql`; the test replays the
same statements over the wire with authentication on and fails when an answer
differs from MySQL's. Statements that define data now affect no rows.

The install and every `wp-cli` command succeed. The front page does not yet
render: a `SELECT DISTINCT` ordered by a column it does not select is refused,
and `SELECT *` sends column names in lower case where WordPress reads
`$post->ID`. The README says so, and the seven statements that still differ
from MySQL (a `LIKE` search that finds no row, the affected-row count of an `UPDATE`
that changes nothing, the two orderings) are marked in the fixture.

Tests: `tests/mysql_wordpress_corpus.rs`.
