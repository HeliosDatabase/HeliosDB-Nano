**A correlated subquery over its own outer table is evaluated per outer row on every route (the 4.42.0 known limit).**

`SELECT id, (SELECT COUNT(*) FROM acct AS a WHERE a.grp = acct.grp) FROM acct` counted the whole table on every row when the statement had no bound parameter: projection pruning dropped the outer columns the select-list subquery reads, so it ran once. Pruning now keeps every column under a select list with a subquery. The same subquery in `JOIN … ON`, which compared with a whole-table result, is refused with 0A000 like every other correlated subquery there. Remove the known-limit paragraph from the release notes that ship this.

Test: `tests/self_correlated_subquery.rs` (select_list_scalar, join_on_is_refused_0a000 no longer ignored).

**A subquery nested inside a correlated subquery may name the outermost row, and a correlated subquery's select list may name the outer row.**

`… WHERE EXISTS (SELECT 1 FROM acct AS a WHERE a.grp = acct.grp AND EXISTS (SELECT 1 FROM acct AS b WHERE b.grp = a.grp AND b.id > acct.id))` and `(SELECT MAX(a.id) - acct.id FROM acct AS a WHERE a.grp = acct.grp)` bind `acct` to the outer row (a qualified reference that no level in between is visible by). Test: `tests/sqlcorrect5_correlated.rs`.
