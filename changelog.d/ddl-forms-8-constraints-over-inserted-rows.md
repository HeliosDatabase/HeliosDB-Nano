**`ALTER TABLE … ADD CONSTRAINT … UNIQUE` / `… CHECK` / `… FOREIGN KEY` works over rows the same transaction inserted, and `ADD … FOREIGN KEY` checks the rows the table already holds.**

What was wrong: a migration that inserts rows and then adds a constraint in one transaction was refused
("… after writing it in the same transaction is not supported", 0A000). And `ALTER TABLE … ADD FOREIGN KEY`
never looked at the rows of the table: it succeeded over rows that reference nothing, in or out of a
transaction, and the table then held rows its own constraint says cannot exist.

What happens now: when the transaction's changes of the table are inserts only, a table-level `ADD
[CONSTRAINT name] UNIQUE (…)`, `ADD [CONSTRAINT name] CHECK (…)` or `ADD [CONSTRAINT name] FOREIGN KEY (…)
REFERENCES …` validates the inserted rows together with the committed ones. A duplicate among them, or against
a committed row, is 23505; a row that violates the CHECK is 23514; a row whose key no referenced row has is
23503; in each case nothing is written. A UNIQUE constraint's index takes the inserted rows' keys, so the
constraint is enforced at once and key lookups find every row after COMMIT.

`ADD … FOREIGN KEY` validates every row of the table, with or without a transaction (a row with NULL in a
referencing column is exempt, as on INSERT; a foreign key of a table to itself is validated too). Schema
statements are not transactional, so the constraint stays after a ROLLBACK. Inside a transaction a committed
row therefore needs a referenced row that is committed and that the transaction has not removed; a row the
transaction inserted may be satisfied by a referenced row the transaction inserted. A constraint declared
`NOT ENFORCED`, or added while foreign key validation is off, is recorded without the check, as before.

Upgrade note: a script that added a foreign key over rows that break it succeeded before and is refused now
with 23503. Remove or repair the rows first, or declare the constraint `NOT ENFORCED`.

Still refused (0A000), as `CREATE INDEX` in a transaction refuses them: a staged UPDATE or DELETE of the
table, a savepoint in the transaction, a table with column storage, a branch session. Also still refused over
a transaction's own rows: `ADD PRIMARY KEY` and the `ADD COLUMN … UNIQUE / CHECK / REFERENCES` forms.

Tests: `tests/constraints_over_staged_inserts.rs`.
