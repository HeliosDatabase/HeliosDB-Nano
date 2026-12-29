### Fixed

**An indexed text that others continue is found after a restart**

An index, `PRIMARY KEY` or `UNIQUE` constraint over text could lose a value at a clean restart, when other values continue it (`https://example.org/a` and `https://example.org/a/b`) and more than ten characters before the point where they part are common to all of them. A search for the value by the index then found nothing, and a `UNIQUE` column accepted it a second time. The row itself was never lost.

The first start after the upgrade builds the indexes from the rows once, which takes longer than a usual start on a large database. That also repairs indexes that had lost a value. If a duplicate was accepted before, both rows are still there: look for them with `SELECT k, count(*) FROM t GROUP BY k HAVING count(*) > 1`.

Tests: `tests/art_prefix_key_index.rs`.
