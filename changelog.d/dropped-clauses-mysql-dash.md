### Fixed

- MySQL listener: `--` starts a comment only when whitespace, a control character or the end of the statement follows
  it, as in MySQL. `UPDATE acct SET credit = 5--1 WHERE id = 1` changes one row to 6; before, everything after the
  dashes was dropped, the `WHERE` clause included.
- A negative value that is put after a minus sign (`q-$1` in a SQL procedure, `q-NEW.q` in a trigger function or a
  rule) no longer turns the rest of the statement into a comment.
