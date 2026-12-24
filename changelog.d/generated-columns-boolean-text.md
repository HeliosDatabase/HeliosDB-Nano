### Fixed

**A boolean sent as text keeps its value: `TRUE`, `yes`, `on` and the other spellings PostgreSQL accepts were stored as false**

A boolean parameter in text format was read as false unless it was exactly `t`, `true` or `1`. A client that sends `TRUE` stored the opposite value and was told that the statement had succeeded; a text that is no boolean at all was stored as false too. The same happened to the elements of a boolean array and, in statements on a table with a primary key, to a literal such as `'on'` or `'True'`.

Every place that reads a boolean from text now follows PostgreSQL: any unique prefix of `true`, `false`, `yes`, `no`, `on` and `off`, in any case, `1` and `0`, with blanks around them. Anything else is refused with `invalid input syntax for type boolean` (22P02). This covers parameters, literals, casts, array elements, comparisons, COPY and the HTTP API.

Values stored by an earlier version stay as they are: the text that was sent is not known any more.

Tests: `tests/param_oid_batch_g5.rs`.
