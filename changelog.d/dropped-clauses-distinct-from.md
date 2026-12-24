### Fixed

- `a IS [NOT] DISTINCT FROM b AND c` is `(a IS [NOT] DISTINCT FROM b) AND c`, as in PostgreSQL. The `AND` or `OR` was
  read as part of the comparison, so `DELETE ... WHERE active IS DISTINCT FROM true AND user_id = 5` deleted rows of
  other users. Views, policies and routines are read again from their text. A `CHECK` constraint of this form that an
  earlier version created keeps its old meaning: drop it and add it again.
